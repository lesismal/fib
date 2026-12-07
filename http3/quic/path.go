package quic

import (
	"crypto/rand"
	"net"
	"slices"
	"time"
)

// minPathDatagram is the smallest datagram worth sending on a path the
// amplification limit holds back: room for a short header, a PATH_CHALLENGE
// or an acknowledgement, and the AEAD's tag.
const minPathDatagram = 64

// pathBudget is how many more bytes may go to an unvalidated path that
// recv bytes arrived on and sent went to.
func pathBudget(recv, sent uint64) int {
	if limit := 3 * recv; limit > sent {
		return int(min(limit-sent, 1<<30))
	}
	return 0
}

// migrateLocked moves a server's connection to the path the packet being
// handled arrived on, which proved to be the client's latest (see
// HandlePathDatagram). The handler hears of the move before the calls the
// packet queued from the event at first on, so that a request the packet
// carries is seen from the address it came from. Callers hold c.mu.
func (c *Conn) migrateLocked(now time.Time, first int) {
	pc, remote := c.rxPC, c.rxRemote
	c.events = slices.Insert(c.events, first, event{kind: evPath})
	if pc == c.prevPC {
		// Back to the path the connection was validating away from, which
		// was validated already: the one it tried is left.
		c.giveUpLocked(c.pc)
		c.pc, c.remote = c.prevPC, c.prevRemote
		c.endValidationLocked()
		c.settlePathLocked()
		return
	}
	if c.pathValidated {
		c.prevPC, c.prevRemote = c.pc, c.remote
	} else {
		// A path that was still being validated is left for this one, and
		// the last validated path stays the one to go back to.
		c.giveUpLocked(c.pc)
	}
	if !sameHost(c.remote, remote) {
		// What was learned of the old path says nothing of a new one,
		// unless only the port changed (RFC 9000 section 9.4). Packets in
		// flight on the old path stay counted until they are acknowledged
		// or lost.
		c.rtt = newRTTStats()
		c.cc.resetPath(now, maxDatagram)
	}
	c.pc, c.remote = pc, remote
	c.pathValidated = false
	c.pathRecv, c.pathSent = 0, 0
	// The new path is not known to carry the datagram size the old one
	// did, so it gets the size every path carries, until it is validated
	// and discovery has looked at it.
	c.setMaxDatagramLocked(maxDatagram)
	c.stopMTUDiscoveryLocked(now)
	_, _ = rand.Read(c.challenge[:])
	c.challengePending = true
	// The challenge is a probe of the new path and goes as a probe timeout's
	// would, past the congestion window: the window is still the old path's,
	// and the packets in flight on it leave no room in it, while what the
	// peer must hear first on the address it moved to is the challenge (RFC
	// 9000 section 9.3). An acknowledgement that came due with it would
	// otherwise be the first packet there, without the challenge.
	c.spaces[spaceApp].probes = max(c.spaces[spaceApp].probes, 1)
	// Three times the larger of the current PTO and the one for a new path
	// (RFC 9000 section 8.2.4).
	initial := newRTTStats()
	c.pathDeadline = now.Add(3 * max(c.rtt.pto(), initial.pto()))
}

// rebindHandshakeLocked moves a server's connection whose handshake is not
// confirmed to the path the Initial or Handshake packet being handled
// arrived on, numbered above every one before it in its space: the client's
// address changed under it, as a NAT rebinding changes it. A client may not
// migrate before then (RFC 9000 section 9), and the packet proves nothing of
// the new address: the client has every key it was sealed with wherever it
// is, and could send it from an address it spoofs. So the move is a
// migration like any other: the new path is challenged, sent to no more than
// three times what arrived on it until the PATH_RESPONSE comes (RFC 9000
// sections 8.2 and 9.3), and left for the one before it if none does; and no
// Handshake packet arriving on it validates the client's address (see
// handlePacket). A copy of an earlier packet, sent from elsewhere, moves
// nothing, as its number is not new. Callers hold c.mu.
func (c *Conn) rebindHandshakeLocked(now time.Time, first int) {
	c.migrateLocked(now, first)
}

// pathValidLocked ends a validation the client answered: the connection
// stays on the new path, and the one it left goes. Callers hold c.mu.
func (c *Conn) pathValidLocked() {
	// The answer to a challenge sent to the address proves it the client's
	// (RFC 9000 section 8.2), which lifts the amplification limit as a
	// Handshake packet on the first path would have.
	c.addressValidated = true
	if c.prevPC != nil {
		c.giveUpLocked(c.prevPC)
	}
	c.endValidationLocked()
	c.settlePathLocked()
}

// settlePathLocked has a connection that settled on a validated path, a new
// one or the one it went back to, send what the config and the peer allow,
// and discover what more the path carries. Callers hold c.mu.
func (c *Conn) settlePathLocked() {
	if c.peerParams != nil {
		c.setMaxDatagramLocked(int(min(uint64(c.config.MaxDatagramSize), c.peerParams.maxUDPPayloadSize)))
	}
	c.startMTUDiscoveryLocked(c.now())
}

// pathFailedLocked ends a validation the client did not answer in time: the
// connection goes back to the path it left, and the new one goes (RFC 9000
// section 9.3.2). Callers hold c.mu.
func (c *Conn) pathFailedLocked() {
	if c.prevPC == nil {
		c.terminateLocked(ErrPathValidation)
		return
	}
	c.giveUpLocked(c.pc)
	c.pc, c.remote = c.prevPC, c.prevRemote
	c.events = append(c.events, event{kind: evPath})
	c.endValidationLocked()
	c.settlePathLocked()
}

// endValidationLocked leaves the connection on a validated path. Callers
// hold c.mu.
func (c *Conn) endValidationLocked() {
	c.prevPC, c.prevRemote = nil, nil
	c.pathValidated = true
	c.challengePending = false
	c.pathDeadline = time.Time{}
	c.pathRecv, c.pathSent = 0, 0
}

// giveUpLocked leaves pc for good; it is closed once the lock is let go.
// Callers hold c.mu.
func (c *Conn) giveUpLocked(pc PacketConn) {
	if pc != nil {
		c.givenUp = append(c.givenUp, pc)
	}
}

// takeGivenUpLocked returns the paths to close. Callers hold c.mu.
func (c *Conn) takeGivenUpLocked() []PacketConn {
	givenUp := c.givenUp
	c.givenUp = nil
	return givenUp
}

// closePaths closes paths a connection has left. Callers hold no lock.
func closePaths(paths []PacketConn) {
	for _, pc := range paths {
		_ = pc.Close()
	}
}

// sameHost reports whether two addresses differ in their ports alone, or not
// at all.
func sameHost(a, b net.Addr) bool {
	ua, ok := a.(*net.UDPAddr)
	ub, ok2 := b.(*net.UDPAddr)
	return ok && ok2 && ua.IP.Equal(ub.IP) && ua.Zone == ub.Zone
}
