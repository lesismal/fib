//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package peer

import (
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/bittorrent/peer/mse"
	"github.com/lesismal/fib/bufferpool"
	"github.com/lesismal/fib/internal/debughook"
)

// recorder reports a connection's events on channels.
type recorder struct {
	HandlerFuncs
	handshakes chan *Conn
	msgs       chan MessageType
	closes     chan error
	writable   chan struct{}
}

func newRecorder() *recorder {
	r := &recorder{
		handshakes: make(chan *Conn, 4),
		msgs:       make(chan MessageType, 64),
		closes:     make(chan error, 4),
		writable:   make(chan struct{}, 4),
	}
	r.Handshake = func(c *Conn) { r.handshakes <- c }
	r.Message = func(_ *Conn, m *Message) { r.msgs <- m.Type }
	r.Close = func(_ *Conn, err error) { r.closes <- err }
	r.Writable = func(*Conn) { r.writable <- struct{}{} }
	return r
}

func recv[T any](t *testing.T, ch chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testTimeout):
		t.Fatalf("no %s", what)
		var zero T
		return zero
	}
}

// rawPeer is the far end of a net.Pipe, driven byte by byte by the test.
type rawPeer struct {
	t    *testing.T
	conn net.Conn
}

func (p rawPeer) write(b []byte) {
	p.t.Helper()
	_ = p.conn.SetWriteDeadline(time.Now().Add(testTimeout))
	if _, err := p.conn.Write(b); err != nil {
		p.t.Fatal(err)
	}
}

func (p rawPeer) send(m *Message) { p.t.Helper(); p.write(AppendMessage(nil, m)) }

func (p rawPeer) read(n int) []byte {
	p.t.Helper()
	_ = p.conn.SetReadDeadline(time.Now().Add(testTimeout))
	b := make([]byte, n)
	if _, err := io.ReadFull(p.conn, b); err != nil {
		p.t.Fatal(err)
	}
	return b
}

var edgeIH = [20]byte{0xed}

// noTimers is a Config without timeouts or keepalives.
func noTimers() Config {
	return Config{HandshakeTimeout: -1, IdleTimeout: -1, KeepaliveInterval: -1}
}

func pipe(t *testing.T) (net.Conn, net.Conn) {
	p1, p2 := net.Pipe()
	t.Cleanup(func() { _ = p1.Close(); _ = p2.Close() })
	return p1, p2
}

func reserved(fast, extended bool) Reserved {
	var r Reserved
	r.SetFast(fast)
	r.SetExtended(extended)
	return r
}

// openRaw opens a Conn over a pipe to a rawPeer, which answers the
// handshake with remote and the info hash ih.
func openRaw(t *testing.T, cfg Config, remote Reserved, ih [20]byte) (*Conn, rawPeer, *recorder) {
	t.Helper()
	srv := NewServer(cfg)
	rec := newRecorder()
	if err := srv.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: rec}); err != nil {
		t.Fatal(err)
	}
	p1, p2 := pipe(t)
	c, err := srv.Open(p1, DialOptions{InfoHash: edgeIH})
	if err != nil {
		t.Fatal(err)
	}
	p := rawPeer{t, p2}
	if h, err := ParseHandshake(p.read(HandshakeLen)); err != nil || h.InfoHash != edgeIH {
		t.Fatalf("handshake %x: %v", h.InfoHash, err)
	}
	p.write(AppendHandshake(nil, &Handshake{Reserved: remote, InfoHash: ih, PeerID: [20]byte{'r'}}))
	return c, p, rec
}

// established is openRaw with the handshake done.
func established(t *testing.T, cfg Config, remote Reserved) (*Conn, rawPeer, *recorder) {
	t.Helper()
	c, p, rec := openRaw(t, cfg, remote, edgeIH)
	if recv(t, rec.handshakes, "handshake") != c {
		t.Fatal("handshake of another Conn")
	}
	return c, p, rec
}

func waitFinished(t *testing.T, c *Conn) error {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for !c.finished.Load() {
		if time.Now().After(deadline) {
			t.Fatal("not closed")
		}
		time.Sleep(time.Millisecond)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeErr
}

func TestConnWithoutFast(t *testing.T) {
	c, p, rec := established(t, noTimers(), reserved(false, false))
	if c.Torrent() == nil || !c.Established() || c.LocalAddr() == nil || c.Fast() || c.Extended() {
		t.Fatal("state after the handshake")
	}
	if err := c.SendExtendedHandshake(&ExtendedHandshake{}); !errors.Is(err, ErrNoExtension) {
		t.Fatalf("extended handshake: %v", err)
	}
	if err := c.SendExtended(ExtMetadata, nil); !errors.Is(err, ErrNoExtension) {
		t.Fatalf("extended: %v", err)
	}
	p.send(&Message{Type: MsgUnchoke})
	recv(t, rec.msgs, "unchoke")
	r1 := Request{0, 0, BlockSize}
	if err := c.Request(r1); err != nil {
		t.Fatal(err)
	}
	if got := c.Requests(nil); len(got) != 1 || got[0] != r1 {
		t.Fatalf("requests %v", got)
	}
	// Without the Fast extension a cancel ends the request.
	if err := c.Cancel(r1); err != nil || c.Outstanding() != 0 {
		t.Fatalf("cancel: %v, %d outstanding", err, c.Outstanding())
	}
	if err := c.Cancel(r1); err != nil {
		t.Fatal(err)
	}
	if err := c.Reject(r1); err != nil {
		t.Fatal(err)
	}
	// And a choke drops every request.
	if err := c.Request(Request{1, 0, BlockSize}); err != nil {
		t.Fatal(err)
	}
	p.send(&Message{Type: MsgChoke})
	recv(t, rec.msgs, "choke")
	if c.Outstanding() != 0 {
		t.Fatalf("%d outstanding after a choke", c.Outstanding())
	}
	// A Fast message from a peer without it ends the connection.
	p.send(&Message{Type: MsgHaveAll})
	if err := recv(t, rec.closes, "close"); !errors.Is(err, ErrProtocol) {
		t.Fatalf("have all: %v", err)
	}
	if err := c.Send(&Message{Type: MsgHave}); !errors.Is(err, ErrClosed) {
		t.Fatalf("send when closed: %v", err)
	}
	// The transport drops what is sent once it is closed.
	c.tr.send(bufferpool.Get(8))
}

func TestConnExtended(t *testing.T) {
	c, p, rec := established(t, noTimers(), reserved(true, true))
	if err := c.SendExtendedHandshake(&ExtendedHandshake{}); err != nil {
		t.Fatal(err)
	}
	for _, m := range []map[string]int{{ExtMetadata: 3}, {ExtPex: 4}} {
		b, err := (&ExtendedHandshake{M: m}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		p.send(&Message{Type: MsgExtended, Data: b})
		recv(t, rec.msgs, "extended handshake")
	}
	// The second handshake adds to the first.
	if h := c.RemoteExtensions(); h.ID(ExtMetadata) != 3 || h.ID(ExtPex) != 4 {
		t.Fatalf("extensions %v", h.M)
	}
	if err := c.SendExtended("ut_none", nil); !errors.Is(err, ErrNoExtension) {
		t.Fatalf("unknown extension: %v", err)
	}
	p.send(&Message{Type: MsgExtended, Data: []byte("x")})
	if err := recv(t, rec.closes, "close"); err == nil {
		t.Fatal("bad extended handshake accepted")
	}
}

func TestConnExtendedRefused(t *testing.T) {
	_, p, rec := established(t, noTimers(), reserved(true, false))
	p.send(&Message{Type: MsgExtended, ExtendedID: 1})
	if err := recv(t, rec.closes, "close"); !errors.Is(err, ErrProtocol) {
		t.Fatalf("extended without the extension: %v", err)
	}
}

func TestConnBadAnswers(t *testing.T) {
	// An answer that is not a handshake.
	srv := NewServer(noTimers())
	rec := newRecorder()
	_ = srv.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: rec})
	p1, p2 := pipe(t)
	if _, err := srv.Open(p1, DialOptions{InfoHash: edgeIH}); err != nil {
		t.Fatal(err)
	}
	p := rawPeer{t, p2}
	p.read(HandshakeLen)
	p.write(make([]byte, HandshakeHeaderLen))
	if err := recv(t, rec.closes, "close"); !errors.Is(err, ErrHandshake) {
		t.Fatalf("garbage: %v", err)
	}

	// An answer for another torrent.
	_, _, rec = openRaw(t, noTimers(), reserved(true, true), [20]byte{0xee})
	if err := recv(t, rec.closes, "close"); !errors.Is(err, ErrInfoHashMismatch) {
		t.Fatalf("other info hash: %v", err)
	}
}

func TestServeConnHandshakes(t *testing.T) {
	srv := NewServer(noTimers())
	rec := newRecorder()
	_ = srv.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: rec})
	other := [20]byte{0xef}
	_ = srv.AddTorrent(&Torrent{InfoHash: other, Handler: newRecorder()})

	// A handshake that comes in parts.
	p1, p2 := pipe(t)
	c := srv.ServeConn(p1)
	p := rawPeer{t, p2}
	hs := AppendHandshake(nil, &Handshake{InfoHash: edgeIH, PeerID: [20]byte{'r'}})
	p.write(hs[:HandshakeHeaderLen+2])
	p.write(hs[HandshakeHeaderLen+2:])
	if recv(t, rec.handshakes, "handshake") != c || c.PeerID() != ([20]byte{'r'}) {
		t.Fatal("handshake in parts")
	}

	// An MSE stream for one torrent whose handshake names another.
	p1, p2 = pipe(t)
	c = srv.ServeConn(p1)
	_, _ = mse.Client(p2, edgeIH, mse.Both, AppendHandshake(nil, &Handshake{InfoHash: other}), testTimeout)
	if err := waitFinished(t, c); !errors.Is(err, ErrInfoHashMismatch) {
		t.Fatalf("SKEY and info hash differ: %v", err)
	}
}

func TestConnCongestion(t *testing.T) {
	cfg := noTimers()
	cfg.MaxQueuedBytes = 1
	for _, drain := range []bool{true, false} {
		c, p, rec := established(t, cfg, reserved(true, true))
		if err := c.SendPiece(0, 0, make([]byte, 1000)); err != nil {
			t.Fatal(err)
		}
		// The piece is stuck in the pipe, nobody reading it. It is flushed,
		// and found congesting, once the read round that delivered the
		// handshake ends, which may be after SendPiece returns (CI
		// 47374135044).
		for deadline := time.Now().Add(testTimeout); !c.Congested(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("not congested")
			}
		}
		if drain {
			p.read(4 + 9 + 1000)
			recv(t, rec.writable, "writable")
			if c.Congested() {
				t.Fatal("congested after draining")
			}
			_ = c.Close()
			recv(t, rec.closes, "close")
			continue
		}
		_ = c.Close()
		recv(t, rec.closes, "close")
		if c.Congested() || len(rec.writable) != 0 {
			t.Fatal("writable after a close")
		}
	}
}

func TestConnNotAttached(t *testing.T) {
	rec := newRecorder()
	srv := NewServer(noTimers())
	if srv.Config().Version != DefaultVersion {
		t.Fatal("config defaults")
	}
	if err := srv.AddTorrent(&Torrent{Handler: rec}); err == nil {
		t.Fatal("torrent without an info hash")
	}
	if err := srv.AddTorrent(&Torrent{InfoHash: edgeIH}); err == nil {
		t.Fatal("torrent without a handler")
	}
	_ = srv.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: rec})
	if _, err := srv.Open(nil, DialOptions{InfoHash: [20]byte{1}}); !errors.Is(err, ErrUnknownTorrent) {
		t.Fatalf("open for no torrent: %v", err)
	}
	srv.OnPriorityData(new(fib.Connection), nil)

	c, err := srv.dialConn(&DialOptions{InfoHash: edgeIH})
	if err != nil {
		t.Fatal(err)
	}
	if c.RemoteAddr() != nil || c.LocalAddr() != nil {
		t.Fatal("addresses before a transport")
	}
	_ = c.Close()
	if err := recv(t, rec.closes, "close"); !errors.Is(err, ErrClosed) {
		t.Fatalf("close while connecting: %v", err)
	}
	// What comes after the close is ignored.
	c.input([]byte{1})
	c.tick()
	dialHandler{c}.OnPriorityData(nil, nil)
	// A transport that arrives after the close is closed.
	p1, p2 := pipe(t)
	startNetTransport(c, p1)
	_ = p2.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := p2.Read(make([]byte, 1)); err == nil {
		t.Fatal("pipe not closed")
	}

	var h HandlerFuncs
	h.OnWritable(c)

	// Without a handshake timeout the timer still looks in once a
	// keepalive could be due.
	cfg := noTimers()
	cfg.KeepaliveInterval = time.Hour
	s2 := NewServer(cfg)
	_ = s2.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: rec})
	p1, _ = pipe(t)
	c, _ = s2.Open(p1, DialOptions{InfoHash: edgeIH})
	c.mu.Lock()
	armed := c.timer != nil
	c.mu.Unlock()
	if !armed {
		t.Fatal("no timer")
	}
	_ = c.Close()
	recv(t, rec.closes, "close")
}

func TestDebugState(t *testing.T) {
	if s := debughook.PeerConnState("x", false); s != "not a *peer.Conn" {
		t.Fatal(s)
	}

	c, _, _ := established(t, noTimers(), reserved(true, true))
	old := debughook.UTPConnState
	t.Cleanup(func() { debughook.UTPConnState = old })
	debughook.UTPConnState = func(any) string { return "utp{test}" }
	if s := debughook.PeerConnState(c, false); !strings.Contains(s, " net{") || !strings.Contains(s, "utp{test}") {
		t.Fatal(s)
	}
	debughook.UTPConnState = func(any) string { return "not a *utp.Conn" }
	if s := debughook.PeerConnState(c, false); strings.Contains(s, "utp") {
		t.Fatal(s)
	}

	srv := NewServer(Config{})
	_ = srv.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: newRecorder()})
	engine := runEngine(t, fib.Binding{Addr: "127.0.0.1:0", Handler: srv})
	addrs, _ := engine.BindingAddrs(0)
	rec := newRecorder()
	cli := NewServer(Config{})
	_ = cli.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: rec})
	if _, err := cli.Dial(engine, DialOptions{Addr: addrs[0].String(), InfoHash: edgeIH}); err != nil {
		t.Fatal(err)
	}
	fc := recv(t, rec.handshakes, "handshake")
	if s := debughook.PeerConnState(fc, true); !strings.Contains(s, " fib{") {
		t.Fatal(s)
	}
	_ = fc.Close()
	recv(t, rec.closes, "close")
}
