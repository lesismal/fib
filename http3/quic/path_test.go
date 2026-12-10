package quic

import (
	"bytes"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesismal/fib/tlstest"
)

// serverPath is a path of the server's to the client: what it sends
// reaches the client, unless it is a black hole, which drops it.
type serverPath struct {
	addr     *net.UDPAddr
	toClient chan []byte
	black    atomic.Bool
	// mtu, when set, drops the datagrams larger than it, and df says
	// SetDontFragment succeeds, which path MTU discovery waits for.
	mtu atomic.Int32
	df  atomic.Bool
	// sent counts the bytes the server sent on the path, black or not.
	sent   atomic.Int64
	mu     sync.Mutex
	closed bool
	// first is the first datagram the path carried, kept for a test that
	// asks what the server's first packet to an address held.
	first []byte
}

func (p *serverPath) SetDontFragment() error {
	if !p.df.Load() {
		return errors.ErrUnsupported
	}
	return nil
}

func (p *serverPath) Send(d []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return net.ErrClosed
	}
	p.sent.Add(int64(len(d)))
	if p.black.Load() || p.mtu.Load() > 0 && len(d) > int(p.mtu.Load()) {
		return nil
	}
	if p.first == nil {
		p.first = bytes.Clone(d)
	}
	select {
	case p.toClient <- bytes.Clone(d):
	default:
	}
	return nil
}

// firstDatagram is the first datagram the path carried, or nil.
func (p *serverPath) firstDatagram() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.first
}

func (p *serverPath) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	return nil
}

func (p *serverPath) isClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

// arrival is a datagram reaching the server, and the path it came on.
type arrival struct {
	d    []byte
	path *serverPath
}

// rebindNet is a network whose client's datagrams reach the server on the
// path current names, as a NAT in front of the client would have them, or
// nowhere while it names none. replay, while set, gets a copy of each of
// them first, as an attacker on the path that raced the client would.
// rebindAfter, while set, becomes current once one datagram has gone, as a
// NAT that rebinds the client during its handshake would have it.
type rebindNet struct {
	toServer    chan arrival
	toClient    chan []byte
	current     atomic.Pointer[serverPath]
	replay      atomic.Pointer[serverPath]
	rebindAfter atomic.Pointer[serverPath]
}

// clientSide is the client's PacketConn on a rebindNet.
type clientSide struct{ n *rebindNet }

func (c clientSide) Send(d []byte) error {
	if p := c.n.replay.Load(); p != nil {
		c.n.toServer <- arrival{bytes.Clone(d), p}
	}
	if p := c.n.current.Load(); p != nil {
		c.n.toServer <- arrival{bytes.Clone(d), p}
	}
	if p := c.n.rebindAfter.Swap(nil); p != nil {
		c.n.current.Store(p)
	}
	return nil
}

func (clientSide) Close() error { return nil }

// pathHandler is a testHandler that counts its path changes.
type pathHandler struct {
	*testHandler
	changes atomic.Int32
}

func (h *pathHandler) OnPathChange(*Conn) { h.changes.Add(1) }

type rebindPair struct {
	n              *rebindNet
	a, b           *serverPath
	client, server *Conn
	clientH        *testHandler
	serverH        *pathHandler
}

// newRebindPair connects a client and a server over a rebindNet whose
// client starts on path a; b is the address a NAT may move it to.
func newRebindPair(t *testing.T) *rebindPair {
	t.Helper()
	return newRebindPairWith(t, nil)
}

// newRebindPairWith is newRebindPair with setup run on the pair before the
// client dials.
func newRebindPairWith(t *testing.T, setup func(*rebindPair)) *rebindPair {
	t.Helper()
	serverTLS, clientTLS, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	serverTLS.NextProtos = []string{"test"}
	clientTLS.NextProtos = []string{"test"}
	n := &rebindNet{toServer: make(chan arrival, 4096), toClient: make(chan []byte, 4096)}
	p := &rebindPair{n: n, clientH: newTestHandler(), serverH: &pathHandler{testHandler: newTestHandler()},
		a: &serverPath{addr: &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1000}, toClient: n.toClient},
		b: &serverPath{addr: &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 2000}, toClient: n.toClient}}
	p.serverH.onData = func(s *Stream, data []byte, fin bool) { _ = s.Write(data, fin) }
	n.current.Store(p.a)
	if setup != nil {
		setup(p)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	var serverMu sync.Mutex
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case a := <-n.toServer:
				serverMu.Lock()
				if p.server == nil {
					if IsInitial(a.d) {
						p.server = Accept(p.a, p.a.addr, Config{TLSConfig: serverTLS}, p.serverH, a.d)
					}
					serverMu.Unlock()
					continue
				}
				s := p.server
				serverMu.Unlock()
				s.HandlePathDatagram(a.path, a.path.addr, a.d)
			case <-done:
				return
			}
		}
	}()
	p.client, err = Dial(clientSide{n}, p.a.addr, Config{TLSConfig: clientTLS}, p.clientH)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer wg.Done()
		for {
			select {
			case d := <-n.toClient:
				p.client.HandleDatagram(d)
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(done)
		wg.Wait()
		serverMu.Lock()
		server := p.server
		serverMu.Unlock()
		for _, c := range []*Conn{p.client, server} {
			if c != nil {
				c.Abort(errTestOver)
			}
		}
	})
	for _, h := range []*testHandler{p.clientH, p.serverH.testHandler} {
		select {
		case <-h.handshake:
		case err := <-h.closed:
			t.Fatalf("closed during handshake: %v", err)
		case <-time.After(10 * time.Second):
			t.Fatal("handshake timed out")
		}
	}
	// The server's goroutine set it before the handshake could end; the
	// lock makes that visible here.
	serverMu.Lock()
	server := p.server
	serverMu.Unlock()
	if server == nil {
		t.Fatal("no server connection")
	}
	return p
}

// echo has the client send msg on a stream of its own and waits for the
// server's echo of it.
func (p *rebindPair) echo(t *testing.T, msg string) {
	t.Helper()
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte(msg), true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, s.ID())
	if got := p.clientH.received(s.ID()); string(got) != msg {
		t.Fatalf("echo %q, want %q", got, msg)
	}
}

// waitPath waits for the server to send on want, with the path validated.
func (p *rebindPair) waitPath(t *testing.T, want *serverPath) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		p.server.mu.Lock()
		on, validated := p.server.pc == PacketConn(want), p.server.pathValidated
		p.server.mu.Unlock()
		if on && validated {
			return
		}
	}
	t.Fatalf("the server does not send on %v, validated", want.addr)
}

// waitClosed waits for a path the server left to be closed, which it is
// once the connection's lock is let go.
func waitClosed(t *testing.T, path *serverPath) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !path.isClosed(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the path to %v the server left is still open", path.addr)
		}
	}
}

// waitChanges waits for the server's handler to have heard of n path
// changes, which it does after the change, once the calls are dispatched.
func (p *rebindPair) waitChanges(t *testing.T, n int32) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); p.serverH.changes.Load() != n; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d path changes, want %d", p.serverH.changes.Load(), n)
		}
	}
}

// A client whose address changes under it, as a NAT rebinding changes it,
// is followed there: the server sends on the new path once the client's
// latest packet arrives on it, validates it, and closes the old one.
func TestServerFollowsRebinding(t *testing.T) {
	p := newRebindPair(t)
	p.echo(t, "before")
	p.n.current.Store(p.b)
	p.echo(t, "across")
	p.waitPath(t, p.b)
	waitClosed(t, p.a)
	if got := p.server.RemoteAddr().String(); got != p.b.addr.String() {
		t.Fatalf("RemoteAddr %s, want %s", got, p.b.addr)
	}
	p.waitChanges(t, 1)
	p.echo(t, "after")
}

// A client whose address changes before its handshake is done is followed
// there too: what the server sends to the address it started on is lost,
// and the handshake ends on the new one, which the old one is left for.
// The new address is another host's, whose path starts afresh.
func TestServerFollowsRebindingDuringHandshake(t *testing.T) {
	p := newRebindPairWith(t, func(p *rebindPair) {
		p.b.addr = &net.UDPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 2000}
		p.a.black.Store(true)
		p.n.rebindAfter.Store(p.b)
	})
	if !p.server.SendsOn(p.b) {
		t.Fatal("the server does not send on the client's new address")
	}
	waitClosed(t, p.a)
	if got := p.server.RemoteAddr().String(); got != p.b.addr.String() {
		t.Fatalf("RemoteAddr %s, want %s", got, p.b.addr)
	}
	p.waitChanges(t, 1)
	p.echo(t, "after")
}

// A packet replayed from another address ahead of the client's own moves
// the server there, but the client's next packet on its own path moves it
// back, and the path the replay came from is left.
func TestServerReturnsFromReplayedPath(t *testing.T) {
	p := newRebindPair(t)
	p.echo(t, "before")
	p.b.black.Store(true)
	p.n.replay.Store(p.b)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("replayed"), true); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); !p.server.SendsOn(p.b); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the replay did not move the server")
		}
	}
	p.n.replay.Store(nil)
	waitFinished(t, p.clientH, s.ID())
	p.waitPath(t, p.a)
	waitClosed(t, p.b)
	if p.a.isClosed() {
		t.Fatal("the client's own path was closed")
	}
	p.echo(t, "after")
}

// A new path the client does not answer on is given up once its validation
// times out, and the server goes back to the path it left.
func TestServerGivesUpUnansweredPath(t *testing.T) {
	p := newRebindPair(t)
	p.echo(t, "before")
	p.b.black.Store(true)
	p.n.current.Store(p.b)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("unanswered"), true); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); !p.server.SendsOn(p.b); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the server did not move")
		}
	}
	// The client goes quiet, so nothing but the timer ends the validation.
	p.n.current.Store(nil)
	p.waitPath(t, p.a)
	waitClosed(t, p.b)
	p.waitChanges(t, 2)
	p.n.current.Store(p.a)
	waitFinished(t, p.clientH, s.ID())
	p.echo(t, "after")
}

// openFirstPacket opens the first packet of d with c's 1-RTT receive keys,
// as c did when the datagram arrived, and returns its payload. Callers hold
// c.mu, the lock the keys are used under.
func openFirstPacket(c *Conn, d []byte) ([]byte, error) {
	pkt := bytes.Clone(d)
	h, err := parseHeader(pkt, len(c.scid))
	if err != nil {
		return nil, err
	}
	rx := c.spaces[spaceApp].rx
	if h.typ != packet1RTT || rx == nil {
		return nil, errors.New("the datagram does not open with a 1-RTT packet")
	}
	largest := int64(c.spaces[spaceApp].recv.largest())
	pn, n, ok := unprotect(pkt, h.pnOffset, rx.hp, largest)
	if !ok {
		return nil, errors.New("the packet number could not be read")
	}
	return rx.open(pkt, h.pnOffset+n, pn)
}

// A server that follows a client to an address that is another host's
// validates it with the first packet it sends there: the PATH_CHALLENGE is
// in it even though the congestion window, still the old path's and full of
// its packets, has no room, since otherwise the acknowledgement that goes
// first would leave without it (RFC 9000 section 9.3). The Interop Runner's
// address rebinding testcase asks for exactly that.
func TestServerChallengesNewAddressFirst(t *testing.T) {
	p := newRebindPairWith(t, func(p *rebindPair) {
		// A new port keeps the congestion window (RFC 9000 section 9.4); an
		// address on another host starts the path afresh, as the NAT
		// rebinding the testcase makes does.
		p.b.addr = &net.UDPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 2000}
	})
	p.echo(t, "before")
	// The window the new path starts with is full of the old path's packets
	// in flight, and then some, so no acknowledgement that arrives during
	// the test frees it.
	p.server.mu.Lock()
	p.server.cc.bytesInFlight = 4 * p.server.cc.cwnd
	p.server.mu.Unlock()
	p.n.current.Store(p.b)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("across"), true); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the server's first datagram on the new path", func() bool {
		return p.b.firstDatagram() != nil
	})
	p.server.mu.Lock()
	on := p.server.pc == PacketConn(p.b)
	challenge := append([]byte{framePathChallenge}, p.server.challenge[:]...)
	p.server.mu.Unlock()
	if !on {
		t.Fatalf("the server sends on %v, not on the address the client moved to", p.a.addr)
	}
	p.client.mu.Lock()
	payload, err := openFirstPacket(p.client, p.b.firstDatagram())
	p.client.mu.Unlock()
	if err != nil {
		t.Fatalf("the server's first datagram on the new path: %v", err)
	}
	if !bytes.Contains(payload, challenge) {
		t.Fatalf("the server's first packet on the new address carried % x, without its PATH_CHALLENGE % x",
			payload, challenge)
	}
}

// A client that, before its handshake is confirmed, sends its packets from
// an address it spoofs as well as from its own, the spoofed copy ahead,
// moves the server there only as a migration: neither the Initial nor the
// Handshake packets from the spoofed address validate it, so the server
// sends there no more than three times what arrived from it, and the 3x
// anti-amplification limit is not lifted for the victim (RFC 9000 sections
// 8.1 and 9). It used to take the first Handshake packet from the new
// address as proof of it, and send there without limit.
func TestServerHandshakeRebindNotValidated(t *testing.T) {
	serverTLS, clientTLS, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	serverTLS.NextProtos = []string{"test"}
	clientTLS.NextProtos = []string{"test"}
	n := &rebindNet{toServer: make(chan arrival, 4096), toClient: make(chan []byte, 4096)}
	a := &serverPath{addr: &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1000}, toClient: n.toClient}
	// The victim: another host, which answers nothing.
	victim := &serverPath{addr: &net.UDPAddr{IP: net.IPv4(198, 51, 100, 7), Port: 443}, toClient: n.toClient}
	victim.black.Store(true)
	n.current.Store(a)
	serverH, clientH := newTestHandler(), newTestHandler()
	var victimRecv atomic.Int64
	var serverMu sync.Mutex
	var server *Conn
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case r := <-n.toServer:
				serverMu.Lock()
				if server == nil {
					if IsInitial(r.d) && r.path == a {
						server = Accept(a, a.addr, Config{TLSConfig: serverTLS}, serverH, r.d)
						// Every later datagram the client sends comes from
						// the victim's address first.
						n.replay.Store(victim)
					}
					serverMu.Unlock()
					continue
				}
				s := server
				serverMu.Unlock()
				if r.path == victim {
					victimRecv.Add(int64(len(r.d)))
				}
				s.HandlePathDatagram(r.path, r.path.addr, r.d)
			case <-done:
				return
			}
		}
	}()
	client, err := Dial(clientSide{n}, a.addr, Config{TLSConfig: clientTLS}, clientH)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer wg.Done()
		for {
			select {
			case d := <-n.toClient:
				client.HandleDatagram(d)
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(done)
		wg.Wait()
		serverMu.Lock()
		s := server
		serverMu.Unlock()
		for _, c := range []*Conn{client, s} {
			if c != nil {
				c.Abort(errTestOver)
			}
		}
	})
	moved := false
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		serverMu.Lock()
		s := server
		serverMu.Unlock()
		if s == nil {
			continue
		}
		s.mu.Lock()
		onVictim := s.pc == PacketConn(victim)
		pathValidated, addressValidated, confirmed := s.pathValidated, s.addressValidated, s.handshakeConfirmed
		s.mu.Unlock()
		if onVictim {
			moved = true
			if pathValidated {
				t.Fatal("the server took the spoofed address as a validated path")
			}
			if addressValidated && !confirmed {
				t.Fatal("a packet from the spoofed address validated it before the handshake was confirmed")
			}
		}
		if sent, recv := victim.sent.Load(), victimRecv.Load(); sent > 3*recv {
			t.Fatalf("the server sent %d bytes to the spoofed address, which sent %d: more than three times as many",
				sent, recv)
		}
	}
	if !moved {
		t.Fatal("the server never moved to the spoofed address, so the test proves nothing")
	}
}

// A server that moves to an address it has not validated, with an
// ack-eliciting Initial packet still to send, sends nothing there when what
// three times the bytes received on the path leaves is less than the 1200 a
// datagram carrying an Initial packet is padded to (RFC 9000 section 14.1):
// the padded datagram would overshoot the amplification limit (sections 8.1
// and 9.3). The Initial waits for the client to send more; a packet that is
// not padded, a Handshake one, still goes within the limit.
func TestPathBudgetHoldsPaddedInitial(t *testing.T) {
	c := frameConn(t)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.odcid = make([]byte, cidLen)
	c.spaces[spaceInitial].tx, c.spaces[spaceInitial].rx = initialKeys(c.odcid, false)
	c.spaces[spaceInitial].cryptoSend.write([]byte("server hello"))
	c.addressValidated = false
	c.bytesSent, c.bytesRecv = 0, 1<<20
	c.pathValidated = false
	// The path has 938 bytes left of three times the 3600 it received, less
	// than the 1200 an Initial datagram is padded to.
	c.pathRecv, c.pathSent = 3600, 3*3600-938
	if got := pathBudget(c.pathRecv, c.pathSent); got != 938 {
		t.Fatalf("path budget %d, want 938", got)
	}
	out := c.appendDatagram(make([]byte, 0, maxDatagram), time.Now())
	if len(out) != 0 {
		t.Fatalf("sent a %d-byte datagram on a path with %d bytes left", len(out), pathBudget(c.pathRecv, c.pathSent))
	}
	// A Handshake packet is not padded, so it goes with what is left.
	c.spaces[spaceHandshake].tx, c.spaces[spaceHandshake].rx = initialKeys(c.odcid, false)
	c.spaces[spaceHandshake].cryptoSend.write([]byte("finished"))
	out = c.appendDatagram(make([]byte, 0, maxDatagram), time.Now())
	if len(out) == 0 || uint64(len(out)) > uint64(pathBudget(c.pathRecv, c.pathSent)) {
		t.Fatalf("sent %d bytes of a Handshake packet on a path with %d bytes left",
			len(out), pathBudget(c.pathRecv, c.pathSent))
	}
	// With room for the padding, the Initial goes, padded.
	c.pathSent = 3*3600 - minInitialDatagram
	out = c.appendDatagram(make([]byte, 0, maxDatagram), time.Now())
	if len(out) != minInitialDatagram {
		t.Fatalf("sent a %d-byte Initial datagram, want %d", len(out), minInitialDatagram)
	}
}
