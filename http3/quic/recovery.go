package quic

import (
	"sync"
	"time"
)

// Loss detection follows RFC 9002; congestion control is in congestion.go.

const (
	packetThreshold  = 3
	timerGranularity = time.Millisecond
	initialRTT       = 333 * time.Millisecond
	// maxProbes is how many probe packets a PTO sends.
	maxProbes = 2
	// maxHandshakeSpeedups is how many times a server sends its Initial
	// data again ahead of its probe timeout (see speedUpHandshakeLocked).
	maxHandshakeSpeedups = 4
	// maxRTT is the largest RTT sample, and ack delay, taken: a minute is
	// far past any real path, and with it the smoothed RTT, its variation
	// and every deadline worked out from them stay bounded whatever a peer
	// puts in its acknowledgements.
	maxRTT = 60 * time.Second
	// maxPTO is the largest probe timeout before backoff, and
	// maxPTOBackoff the largest after it: the idle timeout's floor of three
	// probe timeouts, the closing period and the path validation deadline
	// stay within minutes.
	maxPTO        = 2 * maxRTT
	maxPTOBackoff = 10 * time.Minute
)

// initialWindow is the initial congestion window, in bytes, of a connection
// whose largest datagram is maxDatagramSize bytes: ten datagrams, or 14720
// bytes where that is more, but never less than two datagrams (RFC 9002
// section 7.2). The datagram size is the path's, so a connection that starts
// on a path known to carry more than 1200 bytes starts with a window in
// those bytes rather than in 1200-byte datagrams.
func initialWindow(maxDatagramSize int) uint64 {
	mds := uint64(datagramSize(maxDatagramSize))
	return min(10*mds, max(2*mds, 14720))
}

// minWindow is the least congestion window, in bytes: two datagrams of the
// path's size (RFC 9002 section 7.2).
func minWindow(maxDatagramSize int) uint64 {
	return 2 * uint64(datagramSize(maxDatagramSize))
}

// What a sent packet carried that loss or acknowledgement matters to.
const (
	sfCrypto = iota
	sfStream
	sfMaxData
	sfMaxStreamData
	sfMaxStreamsBidi
	sfMaxStreamsUni
	sfResetStream
	sfStopSending
	sfHandshakeDone
	sfRetireCID
	sfPathChallenge
	sfNewCID
	sfDataBlocked
	sfStreamDataBlocked
	sfStreamsBlockedBidi
	sfStreamsBlockedUni
	sfAckFrequency
	sfNewToken
)

type sentFrame struct {
	kind   uint8
	fin    bool
	stream *Stream
	off, n uint64
}

type sentPacket struct {
	pn uint64
	// ackOf is one more than the largest packet number the packet's ACK
	// frame acknowledged, or zero if it carried none.
	ackOf        uint64
	time         time.Time
	size         int
	ackEliciting bool
	inFlight     bool
	// early says the packet was sent as 0-RTT data.
	early bool
	// mtuProbe says the packet is a probe of path MTU discovery.
	mtuProbe bool
	frames   []sentFrame
	// inline is where frames starts out: a packet of a stream's data
	// carries a frame or two, the end of one stream's and the start of the
	// next one's, which then need no array of their own.
	inline [2]sentFrame
}

// maxFreeSent bounds the sent packets a connection keeps for reuse, and
// maxFreeFrames the frames one of them keeps room for: records a connection
// has in flight at once come back and go out again, and what is kept past
// that is memory for every connection. Records past maxFreeSent go to
// sentPool, which the connections share.
const (
	maxFreeSent   = 16
	maxFreeFrames = 16
)

// maxPooledFrames is the room of the arrays in framesPool.
const maxPooledFrames = 64

// framesPool holds the frame arrays of records whose packets carry more
// frames than fit inline: a packet of the answers to a burst of small
// requests carries a STREAM frame for each, 25 for a client that keeps 25
// in flight, and an array grown for it by doubling cost four allocations a
// packet, the largest of which no record kept (see maxFreeFrames).
var framesPool = sync.Pool{New: func() any { return new([maxPooledFrames]sentFrame) }}

// sentPool holds the sent packet records the connections let go of past
// their own maxFreeSent: a connection sending a large response has hundreds
// of packets in flight, each needing a record until it is acknowledged, and
// allocating each would leave the garbage collector as many to collect.
var sentPool = sync.Pool{New: func() any {
	p := new(sentPacket)
	p.frames = p.inline[:0]
	return p
}}

// newSentPacket returns a record for the packet numbered pn, reusing one
// that was acknowledged or declared lost when there is one: every packet
// sent needs one, and most of them are done with an RTT later. Callers hold
// c.mu.
func (c *Conn) newSentPacket(pn uint64) *sentPacket {
	n := len(c.freeSent)
	if n == 0 {
		p := sentPool.Get().(*sentPacket)
		p.pn = pn
		return p
	}
	p := c.freeSent[n-1]
	c.freeSent[n-1] = nil
	c.freeSent = c.freeSent[:n-1]
	p.pn = pn
	return p
}

// releaseSent takes back a record nothing refers to any more. Callers hold
// c.mu.
func (c *Conn) releaseSent(p *sentPacket) {
	for i := range p.frames {
		if s := p.frames[i].stream; s != nil {
			if s.sentRefs--; s.sentRefs == 0 && s.reusable {
				c.reuseLocked(s)
			}
		}
	}
	frames := p.frames[:0]
	clear(p.frames)
	switch {
	case cap(frames) == maxPooledFrames:
		framesPool.Put((*[maxPooledFrames]sentFrame)(frames[:maxPooledFrames]))
		frames = p.inline[:0]
	case cap(frames) > maxFreeFrames:
		frames = p.inline[:0]
	}
	*p = sentPacket{frames: frames}
	if len(c.freeSent) >= maxFreeSent {
		sentPool.Put(p)
		return
	}
	c.freeSent = append(c.freeSent, p)
}

type rttStats struct {
	latest, smoothed, rttvar, min time.Duration
	hasSample                     bool
	// firstAt is when the first sample was taken: lost packets sent before
	// it say nothing of persistent congestion (RFC 9002 section 7.6.2).
	firstAt time.Time
}

func newRTTStats() rttStats {
	return rttStats{smoothed: initialRTT, rttvar: initialRTT / 2}
}

// update takes an RTT sample and the ack delay the peer reported for it,
// both held to [0, maxRTT], so that no value from the peer can push the
// estimates, or the deadlines worked out from them, out of range.
func (r *rttStats) update(latest, ackDelay time.Duration) {
	latest = min(max(latest, 0), maxRTT)
	ackDelay = min(max(ackDelay, 0), maxRTT)
	r.latest = latest
	if !r.hasSample {
		r.hasSample = true
		r.min = latest
		r.smoothed = latest
		r.rttvar = latest / 2
		return
	}
	r.min = min(r.min, latest)
	adjusted := latest
	if latest-r.min >= ackDelay {
		adjusted = latest - ackDelay
	}
	diff := r.smoothed - adjusted
	if diff < 0 {
		diff = -diff
	}
	r.rttvar = (3*r.rttvar + diff) / 4
	r.smoothed = (7*r.smoothed + adjusted) / 8
}

// pto is the probe timeout before backoff, without the peer's ack delay,
// no longer than maxPTO.
func (r *rttStats) pto() time.Duration {
	return min(r.smoothed+max(4*r.rttvar, timerGranularity), maxPTO)
}

// ptoBackoff is d doubled n times, as a probe timeout backs off, saturating
// at maxPTOBackoff rather than overflowing.
func ptoBackoff(d time.Duration, n int) time.Duration {
	if d <= 0 {
		return d
	}
	if n >= 63 || d > maxPTOBackoff>>n {
		return maxPTOBackoff
	}
	return d << n
}

// peerMaxAckDelay is how long the peer may hold back an acknowledgement.
func (c *Conn) peerMaxAckDelay() time.Duration {
	if c.peerParams != nil {
		return c.peerParams.maxAckDelay
	}
	return 25 * time.Millisecond
}

// onPacketSent records a packet as it leaves.
func (c *Conn) onPacketSent(space int, p *sentPacket) {
	s := &c.spaces[space]
	s.sent.push(p)
	if p.ackEliciting {
		s.lastAckElicitingSent = p.time
		s.ackElicitingInFlight++
		if !c.sentSinceRecv {
			c.sentSinceRecv = true
			c.lastActivity = p.time
		}
	}
	if p.inFlight {
		c.cc.bytesInFlight += uint64(p.size)
	}
	if space == spaceApp {
		c.txPhasePackets++
		if c.bytesSent > ackFrequencyBulk && !c.ackFreqRequested && c.peerParams != nil && c.peerParams.hasMinAckDelay {
			// A bulk transfer, at which point asking the peer to
			// acknowledge less often saves a round of ACK-only datagrams
			// without delaying the feedback of a request (see
			// ackFrequencyBulk). A peer that did not offer the extension
			// is left alone, as is one that ignores the request.
			c.ackFreqRequested, c.ackFreqPending = true, true
			c.ackFreqSeq++
			c.ackFreqDelay = c.ackFrequencyDelay()
			c.ackFreqAsking, c.ackFreqAt = ackFrequencyThreshold, p.time
		}
	}
	if space == spaceHandshake && c.isClient && !c.spaces[spaceInitial].discarded {
		// A client stops using Initial packets once it sends a Handshake
		// one (RFC 9001 section 4.9.1).
		c.discardSpace(spaceInitial)
	}
}

// onAckReceived processes an ACK frame's ranges, largest first.
func (c *Conn) onAckReceived(space int, ranges []pnRange, ackDelay time.Duration, now time.Time) error {
	s := &c.spaces[space]
	if s.discarded {
		// A packet can discard its own space: a server confirms the handshake
		// when it reads the client's Finished, and its Handshake keys go then
		// (RFC 9001 section 4.9.2); the ACK frame that follows the Finished in
		// that same packet then names packets of a space that is gone. Its
		// packet numbers mean nothing anymore, so the acknowledgement is
		// ignored rather than read as one of packets never sent (RFC 9000
		// section 13.1).
		return nil
	}
	largest := ranges[0].hi
	if largest >= s.nextPN {
		return transportErr(errProtocolViolation, "acknowledgement of an unsent packet")
	}
	if int64(largest) > s.largestAcked {
		s.largestAcked = int64(largest)
	}
	// The ranges, smallest first, go only through the slots of packets
	// still waiting: what an ACK frame says again of packets acknowledged
	// before costs nothing.
	acked := c.ackedScratch[:0]
	for i := len(ranges) - 1; i >= 0; i-- {
		lo, hi := max(ranges[i].lo, s.sent.base), min(ranges[i].hi+1, s.sent.end())
		for pn := lo; pn < hi; pn++ {
			if p := s.sent.take(pn); p != nil {
				acked = append(acked, p)
			}
		}
	}
	s.sent.trim()
	if len(acked) == 0 {
		return nil
	}
	c.ackedNew = true
	defer func() {
		for _, p := range acked {
			c.releaseSent(p)
		}
		clear(acked)
		c.ackedScratch = acked[:0]
	}()
	newest := acked[len(acked)-1]
	eliciting, oneRTT := false, false
	for _, p := range acked {
		eliciting = eliciting || p.ackEliciting
		oneRTT = oneRTT || !p.early
	}
	sampled := false
	if newest.pn == largest && eliciting {
		if space == spaceInitial {
			ackDelay = 0
		} else if c.handshakeConfirmed {
			// RFC 9002 section 5.3: once the handshake is confirmed, the
			// ack delay taken is at most the peer's max_ack_delay.
			ackDelay = min(ackDelay, c.peerMaxAckDelay())
		}
		if !c.rtt.hasSample {
			c.rtt.firstAt = now
		}
		c.rtt.update(now.Sub(newest.time), ackDelay)
		sampled = true
	}
	// Whether the window was in use is a matter of what was in flight
	// before this acknowledgement, and before what it shows lost.
	limited := c.cc.limited(c.cc.bytesInFlight, c.paced)
	if space == spaceApp {
		// What the acknowledgement says of the path's MTU comes first: a
		// large packet acknowledged makes those lost before it no black
		// hole.
		for _, p := range acked {
			c.mtuAckedLocked(p, now)
		}
	}
	c.detectLost(space, now)
	if space == spaceApp {
		// HyStart++ judges the round trip of what the peer acknowledges
		// here, after any loss this acknowledgement shows has set the
		// threshold it would exit slow start at.
		c.cc.hystartAck(c.rtt.latest, sampled, largest, s.nextPN)
	}
	for _, p := range acked {
		if p.ackEliciting {
			s.ackElicitingInFlight--
		}
		if p.inFlight {
			c.cc.onAcked(p, now, c.rtt.smoothed, limited)
		}
		for i := range p.frames {
			c.frameAcked(space, &p.frames[i])
		}
		if p.ackOf > s.ackFloor+1 {
			// The peer has the ACK frame, so what it acknowledged need not
			// be again: every ACK would otherwise carry every range still
			// kept, which a peer that skips packet numbers keeps many of.
			s.ackFloor = p.ackOf - 1
			s.recv.forget(s.ackFloor)
		}
	}
	if space == spaceApp && largest >= c.txPhaseFirstPN {
		// A key update may follow an acknowledged packet of this phase.
		c.txPhaseAcked = true
	}
	if space == spaceApp && c.isClient && !c.handshakeConfirmed && oneRTT {
		// An acknowledged 1-RTT packet confirms the handshake as well as
		// HANDSHAKE_DONE would (RFC 9001 section 4.1.2).
		c.confirmHandshake()
	}
	if c.peerCompletedAddressValidation() {
		c.ptoCount = 0
	}
	// What is acknowledged no longer needs probing (RFC 9002 appendix
	// A.7): the timer the probe timeout of the packets was set for is
	// moved now, rather than by the next round of sending, which a handler
	// that is still being called holds back. One that is due sooner than
	// the timer is set for, a packet's loss by time, sets it.
	c.setLossDetectionTimer(now)
	if !c.lossDeadline.IsZero() && (c.timerAt.IsZero() || c.lossDeadline.Before(c.timerAt)) {
		c.armTimerLocked(now)
	}
	return nil
}

// detectLost declares packets lost that are too far behind the largest
// acknowledged one, by count or by time.
func (c *Conn) detectLost(space int, now time.Time) {
	s := &c.spaces[space]
	s.lossTime = time.Time{}
	if s.largestAcked < 0 {
		return
	}
	lossDelay := max(9*max(c.rtt.latest, c.rtt.smoothed)/8, timerGranularity)
	lostSendTime := now.Add(-lossDelay)
	// Only packets up to the largest acknowledged can be lost, and only
	// those are looked at.
	lost := c.lostScratch[:0]
	q := &s.sent
	end := min(uint64(s.largestAcked)+1, q.end())
	for pn := q.base; pn < end; pn++ {
		p := *q.slot(pn)
		if p == nil {
			continue
		}
		if !p.time.After(lostSendTime) || uint64(s.largestAcked) >= p.pn+packetThreshold {
			lost = append(lost, q.take(pn))
			continue
		}
		if t := p.time.Add(lossDelay); s.lossTime.IsZero() || t.Before(s.lossTime) {
			s.lossTime = t
		}
	}
	q.trim()
	if len(lost) == 0 {
		return
	}
	defer func() {
		for _, p := range lost {
			c.releaseSent(p)
		}
		clear(lost)
		c.lostScratch = lost[:0]
	}()
	var latest time.Time
	for _, p := range lost {
		if p.ackEliciting {
			s.ackElicitingInFlight--
		}
		if p.inFlight {
			c.cc.bytesInFlight -= uint64(p.size)
			if !p.mtuProbe {
				// A probe lost for its size says nothing of congestion
				// (RFC 9000 section 14.4).
				latest = p.time
			}
		}
		if space == spaceApp {
			c.mtuLostLocked(p, now)
		}
		for i := range p.frames {
			c.frameLost(space, &p.frames[i])
		}
	}
	if space == spaceApp {
		c.mtuCheckBlackHoleLocked(now)
	}
	if !latest.IsZero() {
		c.cc.onCongestion(latest, now)
		if c.persistentCongestion(lost) {
			c.cc.onPersistentCongestion()
		}
		c.askForAcks(now)
	}
}

// persistentCongestion reports whether packets just declared lost, in
// packet number order, establish persistent congestion (RFC 9002 section
// 7.6): two ack-eliciting ones sent further apart than three probe timeouts
// without backoff, both after the first round-trip sample, with every packet
// numbered between them lost as well. A packet number missing between two
// lost ones was acknowledged, or declared lost before; either ends the run,
// so that an acknowledgement in between is never missed.
func (c *Conn) persistentCongestion(lost []*sentPacket) bool {
	if !c.rtt.hasSample {
		return false
	}
	span := (c.rtt.smoothed + max(4*c.rtt.rttvar, timerGranularity) + c.peerMaxAckDelay()) * persistentCongestionThreshold
	var first *sentPacket
	for i, p := range lost {
		if i > 0 && p.pn != lost[i-1].pn+1 {
			first = nil
		}
		if !p.ackEliciting || p.mtuProbe {
			continue
		}
		if p.time.Before(c.rtt.firstAt) {
			first = nil
			continue
		}
		if first == nil {
			first = p
		} else if p.time.Sub(first.time) > span {
			return true
		}
	}
	return false
}

func (c *Conn) frameAcked(space int, f *sentFrame) {
	switch f.kind {
	case sfCrypto:
		c.spaces[space].cryptoSend.onAck(f.off, f.n)
	case sfStream:
		f.stream.onDataAcked(f.off, f.n, f.fin)
	case sfResetStream:
		f.stream.onResetAcked()
	}
}

func (c *Conn) frameLost(space int, f *sentFrame) {
	switch f.kind {
	case sfCrypto:
		c.spaces[space].cryptoSend.onLost(f.off, f.n)
	case sfStream:
		f.stream.onDataLost(f.off, f.n, f.fin)
	case sfMaxData:
		c.maxDataPending = true
	case sfMaxStreamData:
		f.stream.onMaxDataLost()
	case sfMaxStreamsBidi:
		c.maxStreamsBidiPending = true
	case sfMaxStreamsUni:
		c.maxStreamsUniPending = true
	case sfResetStream:
		f.stream.onResetLost()
	case sfStopSending:
		f.stream.onStopSendingLost()
	case sfHandshakeDone:
		c.handshakeDonePending = true
	case sfRetireCID:
		c.retireCIDs = append(c.retireCIDs, f.off)
	case sfNewCID:
		c.newCIDLost(f.off)
	case sfDataBlocked:
		c.dataBlocked.lost(f.off, c.peerMaxData)
	case sfStreamsBlockedBidi:
		c.streamsBlocked[0].lost(f.off, c.peerMaxBidi)
	case sfStreamsBlockedUni:
		c.streamsBlocked[1].lost(f.off, c.peerMaxUni)
	case sfStreamDataBlocked:
		f.stream.onBlockedLost(f.off)
	case sfPathChallenge:
		// The challenge of the path being validated goes again, whichever
		// path the lost one was for.
		c.challengePending = !c.pathValidated
	case sfNewToken:
		// A lost token goes again, freshly made: a client without one is
		// retried on its next connection (RFC 9000 section 13.3).
		c.newTokenPending = true
	case sfAckFrequency:
		// The peer may not have the request, so it goes again with the
		// same sequence number, which a peer that had it ignores.
		c.ackFreqPending = true
	}
}

// peerCompletedAddressValidation reports whether the peer can no longer be
// stuck waiting for this side to prove its address, which only a client
// has to (RFC 9002 section 6.2.2.1).
func (c *Conn) peerCompletedAddressValidation() bool {
	return !c.isClient || c.handshakeConfirmed || c.spaces[spaceHandshake].largestAcked >= 0
}

func (c *Conn) atAmplificationLimit() bool {
	return !c.isClient && (!c.addressValidated && c.bytesSent+maxDatagram > 3*c.bytesRecv ||
		!c.pathValidated && pathBudget(c.pathRecv, c.pathSent) < minPathDatagram)
}

// lossTimeSpace is the space with the earliest time-threshold loss timer.
func (c *Conn) lossTimeSpace() (time.Time, int) {
	var t time.Time
	space := 0
	for i := range c.spaces {
		if lt := c.spaces[i].lossTime; !lt.IsZero() && (t.IsZero() || lt.Before(t)) {
			t, space = lt, i
		}
	}
	return t, space
}

func (c *Conn) ackElicitingInFlight() bool {
	for i := range c.spaces {
		if c.spaces[i].ackElicitingInFlight > 0 {
			return true
		}
	}
	return false
}

// ptoTimeSpace is when the probe timeout fires and for which space.
func (c *Conn) ptoTimeSpace(now time.Time) (time.Time, int) {
	duration := ptoBackoff(c.rtt.pto(), c.ptoCount)
	if !c.ackElicitingInFlight() {
		if c.spaces[spaceHandshake].tx != nil {
			return now.Add(duration), spaceHandshake
		}
		return now.Add(duration), spaceInitial
	}
	var t time.Time
	space := spaceInitial
	for i := range c.spaces {
		s := &c.spaces[i]
		if s.ackElicitingInFlight == 0 {
			continue
		}
		d := duration
		if i == spaceApp {
			// 1-RTT packets wait for the handshake to be confirmed, unless
			// they are all that is left in flight: the handshake's own
			// packets may have been declared lost and be waiting behind
			// them for room in the congestion window.
			if !c.handshakeConfirmed && !t.IsZero() {
				break
			}
			if c.handshakeConfirmed {
				d += ptoBackoff(c.peerMaxAckDelay(), c.ptoCount)
			}
		}
		if pt := s.lastAckElicitingSent.Add(d); t.IsZero() || pt.Before(t) {
			t, space = pt, i
		}
	}
	return t, space
}

// setLossDetectionTimer works out when loss detection next has something to
// do.
func (c *Conn) setLossDetectionTimer(now time.Time) {
	if t, _ := c.lossTimeSpace(); !t.IsZero() {
		c.lossDeadline = t
		return
	}
	if c.atAmplificationLimit() || !c.ackElicitingInFlight() && c.peerCompletedAddressValidation() {
		c.lossDeadline = time.Time{}
		return
	}
	c.lossDeadline, _ = c.ptoTimeSpace(now)
}

func (c *Conn) onLossDetectionTimeout(now time.Time) {
	if t, space := c.lossTimeSpace(); !t.IsZero() {
		c.detectLost(space, now)
		return
	}
	if !c.ackElicitingInFlight() {
		// The client's handshake packets may all have arrived while the
		// server, not yet sure of its address, waits: prompt it.
		if c.spaces[spaceHandshake].tx != nil {
			c.spaces[spaceHandshake].probes = 1
		} else {
			c.spaces[spaceInitial].probes = 1
		}
	} else {
		_, space := c.ptoTimeSpace(now)
		if space == spaceApp && c.handshakeConfirmed && c.ptoCount+1 >= mtuBlackHolePTOs && c.maxDatagram > maxDatagram {
			// Nothing sent in that long has been acknowledged: the path may
			// have stopped carrying large datagrams, and the probes go
			// with the size every path carries.
			c.mtuBlackHoleLocked(now)
		}
		c.probe(space)
	}
	c.ptoCount++
}

// speedUpHandshakeLocked has a server send what its Initial packets in
// flight carried again, now rather than at its probe timeout, for a client
// Initial that elicits an acknowledgement and brings no handshake data the
// server lacks: the ClientHello again, or a PING, which is what a client
// sends when its own probe timeout fires. Either says the client did not
// get all of the server's Initial data, the ServerHello it cannot go on
// without, or got it and its acknowledgement was lost (RFC 9002 section
// 6.2.3). It does so a few times a connection: what it sends is held to
// three times what the client sent, as everything before the client's
// address is validated is, and its probe timeout still backs off as it
// would. Callers hold c.mu.
func (c *Conn) speedUpHandshakeLocked() {
	if c.handshakeSpeedups >= maxHandshakeSpeedups || c.spaces[spaceInitial].ackElicitingInFlight == 0 {
		return
	}
	c.handshakeSpeedups++
	c.probe(spaceInitial)
}

// probe gets a space ready to send probe packets, carrying again what its
// oldest packets in flight carried, since that is what the peer most likely
// lacks.
func (c *Conn) probe(space int) {
	s := &c.spaces[space]
	s.probes = maxProbes
	// Handshake data waiting to be sent again goes out with the probes,
	// whatever the congestion window says, or the handshake could wait
	// forever behind packets that cannot be acknowledged without it.
	for i := spaceInitial; i < spaceApp; i++ {
		hs := &c.spaces[i]
		if i != space && hs.tx != nil && !hs.discarded && (hs.cryptoSend.hasLost() || hs.cryptoSend.next < hs.cryptoSend.end()) {
			hs.probes = max(hs.probes, 1)
		}
	}
	n := 0
	s.sent.each(s.sent.end(), func(p *sentPacket) bool {
		if !p.ackEliciting {
			return true
		}
		for i := range p.frames {
			c.frameLost(space, &p.frames[i])
		}
		n++
		return space != spaceApp || n < maxProbes
	})
}

// discardSpace drops a space's keys and what it had in flight, once the
// handshake has moved past it.
func (c *Conn) discardSpace(space int) {
	s := &c.spaces[space]
	if s.discarded {
		return
	}
	s.sent.each(s.sent.end(), func(p *sentPacket) bool {
		if p.inFlight {
			c.cc.bytesInFlight -= uint64(p.size)
		}
		return true
	})
	*s = pnSpace{discarded: true, largestAcked: s.largestAcked}
	c.ptoCount = 0
}

// rejectEarlyLocked is what a client does when the server turns its 0-RTT data
// away, or a Retry makes it start over: the early packets are given up on,
// without the congestion response a loss gets, and what they carried is
// sent again. Callers hold c.mu.
func (c *Conn) resendEarlyLocked() {
	s := &c.spaces[spaceApp]
	for pn := s.sent.base; pn < s.sent.end(); pn++ {
		p := *s.sent.slot(pn)
		if p == nil || !p.early {
			continue
		}
		s.sent.take(pn)
		if p.ackEliciting {
			s.ackElicitingInFlight--
		}
		if p.inFlight {
			c.cc.bytesInFlight -= uint64(p.size)
		}
		for i := range p.frames {
			c.frameLost(spaceApp, &p.frames[i])
		}
		c.releaseSent(p)
	}
	s.sent.trim()
	c.wantFlush = true
}
