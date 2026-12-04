package utp

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesismal/fib/internal/debughook"
)

// The tests here drive a Mux by hand: datagrams built by the test go in
// through HandleDatagram, and what the Mux sends is captured, so that each
// branch of the protocol is reached by the packet that leads to it.

var edgePeer = netip.MustParseAddrPort("10.1.2.3:4000")

// capMux is a Mux whose datagrams are kept for the test to read.
type capMux struct {
	m    *Mux
	mu   sync.Mutex
	sent []header
}

func newCapMux(t *testing.T, cfg Config) *capMux {
	t.Helper()
	cm := &capMux{}
	cm.m = NewMux(cfg, nil, func(_ netip.AddrPort, dgrams [][]byte) {
		cm.mu.Lock()
		defer cm.mu.Unlock()
		for _, d := range dgrams {
			if h, _, _, ok := parse(d); ok {
				cm.sent = append(cm.sent, h)
			}
		}
	})
	cm.m.randSeq = func() uint16 { return 1000 }
	t.Cleanup(func() { _ = cm.m.Close() })
	return cm
}

// take returns the packets sent since the last take.
func (cm *capMux) take() []header {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	s := cm.sent
	cm.sent = nil
	return s
}

// feed hands the Mux a datagram from edgePeer, and flushes.
func (cm *capMux) feed(b []byte) {
	cm.m.HandleDatagram(edgePeer, b)
	cm.m.Flush()
}

type pktOpt struct {
	typ           uint8
	connID        uint16
	seq, ack      uint16
	wnd           uint32
	tsDiff        uint32
	sack, payload []byte
}

func mkpkt(o pktOpt) []byte {
	b := make([]byte, HeaderSize, HeaderSize+6+len(o.payload))
	h := header{typ: o.typ, connID: o.connID, tsDiff: o.tsDiff, wnd: o.wnd, seq: o.seq, ack: o.ack}
	if o.sack != nil {
		h.ext = extSACK
		b = append(b, 0, byte(len(o.sack)))
		b = append(b, o.sack...)
	}
	putHeader(b, h)
	return append(b, o.payload...)
}

// synRecv has the Mux accept a SYN of connection ID id, sequence number 500
// and a window of wnd, and returns the connection, in stateSynRecv. Its own
// sequence numbers start at 1000.
func synRecv(t *testing.T, cm *capMux, id uint16, wnd uint32) *Conn {
	t.Helper()
	cm.feed(mkpkt(pktOpt{typ: stSyn, connID: id, seq: 500, wnd: wnd}))
	select {
	case c := <-cm.m.accepts:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("the SYN was not accepted")
		return nil
	}
}

// accepted is synRecv followed by the initiator's acknowledgement, which
// connects it: the next packet it expects is 501, and its own next is 1000.
func accepted(t *testing.T, cm *capMux, id uint16, wnd uint32) *Conn {
	t.Helper()
	c := synRecv(t, cm, id, wnd)
	cm.feed(mkpkt(pktOpt{typ: stState, connID: id + 1, seq: 501, ack: 999, wnd: wnd, tsDiff: 1<<31 - 1}))
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != stateConnected {
		t.Fatalf("state %v after the initiator's ack", c.state)
	}
	return c
}

func inflight(c *Conn) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inflightPkts
}

func TestEdgeIgnoredPackets(t *testing.T) {
	cm := newCapMux(t, Config{RecvBuffer: 1000})
	c := synRecv(t, cm, 100, 1<<20)
	// An acknowledgement of a packet never sent is dropped, and leaves the
	// handshake where it was.
	cm.feed(mkpkt(pktOpt{typ: stState, connID: 101, seq: 501, ack: 1005, wnd: 1 << 20}))
	c.mu.Lock()
	st := c.state
	c.mu.Unlock()
	if st != stateSynRecv {
		t.Fatalf("state %v after an ack of what was never sent", st)
	}

	// Data past the reorder buffer's room is dropped: a gap at 501, and
	// full packets from 510 on.
	cm.feed(mkpkt(pktOpt{typ: stState, connID: 101, seq: 501, ack: 999, wnd: 1 << 20}))
	full := make([]byte, DefaultPacketSize-HeaderSize)
	for i := range 12 {
		cm.feed(mkpkt(pktOpt{typ: stData, connID: 101, seq: uint16(510 + i), ack: 999, wnd: 1 << 20, payload: full}))
	}
	c.mu.Lock()
	kept, keptBytes := c.reorderCount, c.reorderBytes
	limit := c.cfg.RecvBuffer + c.slack()
	c.mu.Unlock()
	if keptBytes > limit || kept >= 12 {
		t.Fatalf("kept %d packets, %d bytes, past the limit %d", kept, keptBytes, limit)
	}

	// After an out-of-order FIN, data past it is not the peer's.
	c2 := accepted(t, cm, 200, 1<<20)
	cm.feed(mkpkt(pktOpt{typ: stFin, connID: 201, seq: 503, ack: 999, wnd: 1 << 20}))
	cm.feed(mkpkt(pktOpt{typ: stData, connID: 201, seq: 504, ack: 999, wnd: 1 << 20, payload: []byte("x")}))
	c2.mu.Lock()
	kept = c2.reorderCount
	c2.mu.Unlock()
	if kept != 1 {
		t.Fatalf("kept %d packets ahead, want the FIN alone", kept)
	}

	// In-order data with no room for the reader is dropped, for the peer
	// to send again.
	c3 := accepted(t, cm, 300, 1<<20)
	for i := range 12 {
		cm.feed(mkpkt(pktOpt{typ: stData, connID: 301, seq: uint16(501 + i), ack: 999, wnd: 1 << 20, payload: full}))
	}
	c3.mu.Lock()
	got, ackNr := c3.rbufLen(), c3.ackNr
	limit = c3.cfg.RecvBuffer + c3.slack()
	c3.mu.Unlock()
	if got > limit || ackNr == 512 {
		t.Fatalf("buffered %d bytes (limit %d), ackNr %d", got, limit, ackNr)
	}
}

// TestEdgeSackedBeforeCumulative: packets a SACK acknowledged are gone when
// the cumulative acknowledgement reaches them.
func TestEdgeSackedBeforeCumulative(t *testing.T) {
	cm := newCapMux(t, Config{NoDelay: true})
	c := accepted(t, cm, 100, 1<<20)
	for range 5 {
		if _, err := c.Write([]byte("0123456789")); err != nil {
			t.Fatal(err)
		}
	}
	if n := inflight(c); n != 5 {
		t.Fatalf("%d packets in flight, want 5", n)
	}
	// 1002..1004 arrived, 1000 and 1001 did not: bits 1..3 past base 1001.
	cm.feed(mkpkt(pktOpt{typ: stState, connID: 101, seq: 501, ack: 999, wnd: 1 << 20, sack: []byte{0x0e, 0, 0, 0}}))
	cm.feed(mkpkt(pktOpt{typ: stState, connID: 101, seq: 501, ack: 1001, wnd: 1 << 20}))
	if n := inflight(c); n != 0 {
		t.Fatalf("%d packets in flight after all were acknowledged", n)
	}
}

// TestEdgeTimeouts runs each of a connection's deadlines by hand.
func TestEdgeTimeouts(t *testing.T) {
	cm := newCapMux(t, Config{NoDelay: true})

	// The handshake of an accepted connection times out.
	c := synRecv(t, cm, 100, 1<<20)
	c.mu.Lock()
	c.checkTimeouts(c.handshakeAt)
	c.unlock()
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, ErrTimeout) {
		t.Fatalf("read after the handshake timed out: %v", err)
	}

	// The retransmission timeout sends the oldest at once, and the rest
	// as the window lets them.
	c = accepted(t, cm, 200, 1<<20)
	for range 3 {
		if _, err := c.Write([]byte("abc")); err != nil {
			t.Fatal(err)
		}
	}
	cm.take()
	c.mu.Lock()
	c.checkTimeouts(c.rtoAt)
	c.unlock()
	if n := len(cm.take()); n < 3 {
		t.Fatalf("%d packets sent after the timeout, want the 3 in flight", n)
	}

	// Past its retries, a connection ends with ErrTimeout.
	c.mu.Lock()
	c.retransmits = dataRetries
	c.checkTimeouts(c.rtoAt)
	c.unlock()
	if _, err := c.Write([]byte("x")); !errors.Is(err, ErrTimeout) {
		t.Fatalf("write after the retries: %v", err)
	}

	// A closed one, past its retries, ends quietly.
	c = accepted(t, cm, 300, 1<<20)
	if _, err := c.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	c.mu.Lock()
	c.retransmits = dataRetries
	c.checkTimeouts(c.rtoAt)
	st, cerr := c.state, c.err
	c.unlock()
	if st != stateDone || cerr != nil {
		t.Fatalf("closed connection past its retries: state %v err %v", st, cerr)
	}

	// Close's linger runs out with data still unacknowledged.
	c = accepted(t, cm, 400, 1<<20)
	if _, err := c.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	c.mu.Lock()
	c.checkTimeouts(c.closeAt)
	st = c.state
	c.unlock()
	if st != stateDone {
		t.Fatalf("state %v after the linger", st)
	}
	if !closedOrSent(cm.take(), stReset) {
		t.Fatal("no RESET after the linger")
	}

	// A zero window is probed: a packet goes past it once the probe is
	// due.
	c = accepted(t, cm, 500, 0)
	if _, err := c.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	at, n := c.zeroWndAt, c.inflightPkts
	c.mu.Unlock()
	if at == 0 || n != 0 {
		t.Fatalf("zero window: probe at %d, %d in flight", at, n)
	}
	c.mu.Lock()
	c.checkTimeouts(at)
	c.unlock()
	if n := inflight(c); n != 1 {
		t.Fatalf("%d packets in flight after the probe, want 1", n)
	}
}

func closedOrSent(hs []header, typ uint8) bool {
	for _, h := range hs {
		if h.typ == typ {
			return true
		}
	}
	return false
}

// dialing starts a Dial on cm's Mux and returns the connection being
// dialed, and the Dial's result.
func dialing(t *testing.T, cm *capMux) (*Conn, chan error) {
	t.Helper()
	res := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	go func() {
		_, err := cm.m.Dial(ctx, edgePeer)
		res <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		cm.m.mu.Lock()
		for _, c := range cm.m.conns {
			cm.m.mu.Unlock()
			return c, res
		}
		cm.m.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	t.Fatal("Dial made no connection")
	return nil, nil
}

func dialResult(t *testing.T, res chan error) error {
	t.Helper()
	select {
	case err := <-res:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Dial did not return")
		return nil
	}
}

func TestEdgeDial(t *testing.T) {
	// A RESET answering the SYN refuses the connection.
	cm := newCapMux(t, Config{})
	c, res := dialing(t, cm)
	c.mu.Lock()
	id := c.recvID
	c.mu.Unlock()
	cm.feed(mkpkt(pktOpt{typ: stReset, connID: id}))
	if err := dialResult(t, res); !errors.Is(err, ErrRefused) {
		t.Fatalf("dial refused: %v", err)
	}

	// A stale acknowledgement does not answer the SYN; a current one does.
	c, res = dialing(t, cm)
	c.mu.Lock()
	id = c.recvID
	c.mu.Unlock()
	cm.feed(mkpkt(pktOpt{typ: stState, connID: id, seq: 70, ack: 990, wnd: 1 << 20}))
	c.mu.Lock()
	st := c.state
	c.mu.Unlock()
	if st != stateSynSent {
		t.Fatalf("state %v after a stale ack", st)
	}
	cm.feed(mkpkt(pktOpt{typ: stState, connID: id, seq: 70, ack: 1000, wnd: 1 << 20}))
	if err := dialResult(t, res); err != nil {
		t.Fatalf("dial: %v", err)
	}

	// A connection closed while it is dialed ends the Dial.
	cm2 := newCapMux(t, Config{})
	c, res = dialing(t, cm2)
	_ = c.Close()
	if err := dialResult(t, res); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("dial of a closed connection: %v", err)
	}

	// A closed Mux dials nothing.
	_ = cm2.m.Close()
	if _, err := cm2.m.Dial(context.Background(), edgePeer); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("dial on a closed Mux: %v", err)
	}
}

func TestEdgeMux(t *testing.T) {
	cm := newCapMux(t, Config{MaxConns: 1})
	if a, ok := cm.m.Addr().(*net.UDPAddr); !ok || a.Port != 0 {
		t.Fatalf("Addr of a Mux made without one: %v", cm.m.Addr())
	}
	synRecv(t, cm, 100, 1<<20)
	// Past MaxConns a SYN is dropped.
	cm.feed(mkpkt(pktOpt{typ: stSyn, connID: 200, seq: 500, wnd: 1 << 20}))
	if n := cm.m.Len(); n != 1 {
		t.Fatalf("%d connections, MaxConns 1", n)
	}
	cm.m.abortAddr(edgePeer, net.ErrClosed)
	waitGone(t, cm.m)

	// The RESETs remembered are pruned of the old ones when full...
	cm.take()
	now := micros()
	cm.m.mu.Lock()
	for i := range rstInfoLimit {
		cm.m.rsts[rstKey{edgePeer, uint16(i), 0}] = now - int64(2*rstInfoTimeout/time.Microsecond)
	}
	cm.m.mu.Unlock()
	cm.feed(mkpkt(pktOpt{typ: stData, connID: 5000, seq: 1}))
	if !closedOrSent(cm.take(), stReset) {
		t.Fatal("no RESET once the old ones were pruned")
	}
	// ...and none is sent while all are recent.
	cm.m.mu.Lock()
	clear(cm.m.rsts)
	for i := range rstInfoLimit {
		cm.m.rsts[rstKey{edgePeer, uint16(i), 0}] = now
	}
	cm.m.mu.Unlock()
	cm.feed(mkpkt(pktOpt{typ: stData, connID: 5001, seq: 1}))
	if closedOrSent(cm.take(), stReset) {
		t.Fatal("a RESET past the limit")
	}
}

// TestEdgeConnAPI covers the calls on a connection in the states that
// short-circuit them.
func TestEdgeConnAPI(t *testing.T) {
	cm := newCapMux(t, Config{})
	c := accepted(t, cm, 100, 1<<20)
	if c.RemoteAddrPort() != edgePeer {
		t.Fatalf("RemoteAddrPort %v", c.RemoteAddrPort())
	}
	if n, err := c.Read(nil); n != 0 || err != nil {
		t.Fatalf("empty read: %d %v", n, err)
	}
	_ = c.SetDeadline(time.Now().Add(-time.Second))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read past the deadline: %v", err)
	}
	_ = c.SetDeadline(time.Time{})

	// A connection that ended with no error reports net.ErrClosed.
	c.mu.Lock()
	c.destroy(nil, micros())
	c.destroy(ErrReset, micros())
	c.unlock()
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("read: %v", err)
	}
	if _, err := c.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("write: %v", err)
	}
	if err := c.CloseWrite(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("CloseWrite: %v", err)
	}
	_ = c.Close()
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// An accepted connection closed before it sent anything just ends.
	c = synRecv(t, cm, 200, 1<<20)
	_ = c.Close()
	c.mu.Lock()
	st := c.state
	c.mu.Unlock()
	if st != stateDone {
		t.Fatalf("state %v after Close in the handshake", st)
	}
}

func TestEdgeDirect(t *testing.T) {
	m := NewMux(Config{}, nil, func(netip.AddrPort, [][]byte) {})
	defer m.Close()

	if got := rttOf(&outPacket{sentAt: 10}, 5); got != 50000 {
		t.Fatalf("rttOf a packet sent in the future: %d", got)
	}

	// An acknowledgement reaching a packet never sent stops there.
	c := m.newConn(edgePeer, 1, 2, false)
	c.state = stateConnected
	c.out.put(5, &outPacket{seq: 5}, 5)
	c.seqNr, c.inflightPkts = 6, 1
	c.takeAcks(header{typ: stState, ack: 5, wnd: 1 << 20}, nil, 1000)
	if c.inflightPkts != 1 {
		t.Fatalf("%d in flight after acking a packet never sent", c.inflightPkts)
	}

	// A SACK whose hole is already gone sends nothing for it.
	c = m.newConn(edgePeer, 3, 4, false)
	c.seqNr, c.inflightPkts = 1010, 10
	for s := uint16(1000); s < 1010; s++ {
		if s != 1001 {
			c.out.put(s, &outPacket{seq: s, transmissions: 1}, 1000)
		}
	}
	c.selectiveAck(1002, []byte{0x0e, 0, 0, 0}, 1000)
	for _, s := range c.resendNow {
		if s == 1001 {
			t.Fatal("a packet already gone is sent again")
		}
	}

	// A queuing delay near the target ends slow start.
	c = m.newConn(edgePeer, 5, 6, false)
	c.ourHist.add(1000, 0)
	for range curDelaySize {
		c.ourHist.add(1000+uint32(DefaultTargetDelay/time.Microsecond), 0)
	}
	c.ccontrol(1000, 1<<40, 0)
	if c.slowStart {
		t.Fatal("still in slow start past the delay target")
	}

	// The base delay forgets samples older than its history.
	var d delayHist
	d.add(50, 0)
	d.add(60, delayBaseStep+1)
	for i := int64(2); i <= delayBaseHistory; i++ {
		d.add(200, i*(delayBaseStep+1))
	}
	if d.base != 60 {
		t.Fatalf("base delay %d, want 60 once 50 aged out", d.base)
	}

	// A packet whose extensions run past its end is not uTP.
	b := mkpkt(pktOpt{typ: stState})
	b[1] = extSACK
	if _, _, _, ok := parse(b); ok {
		t.Fatal("a truncated extension parsed")
	}
}

func TestEdgeDebugHook(t *testing.T) {
	if s := debughook.UTPConnState("x"); !strings.Contains(s, "not a") {
		t.Fatalf("state of a non-Conn: %q", s)
	}
	m := NewMux(Config{}, nil, func(netip.AddrPort, [][]byte) {})
	defer m.Close()
	c := m.newConn(edgePeer, 1, 2, false)
	c.seqNr, c.inflightPkts = 6, 1
	c.lastSent = micros()
	if s := debughook.UTPConnState(c); !strings.Contains(s, "acked") {
		t.Fatalf("state with the oldest acknowledged: %q", s)
	}
	c.out.put(5, &outPacket{seq: 5, transmissions: 1, sentAt: micros()}, 5)
	if s := debughook.UTPConnState(c); !strings.Contains(s, "seq=5") {
		t.Fatalf("state with a packet in flight: %q", s)
	}
}
