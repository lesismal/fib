//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package peer

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/lesismal/fib"
)

func TestConfigWriteQueueDefaults(t *testing.T) {
	cfg := Config{}
	cfg.setDefaults()
	if cfg.MaxWriteQueueBytes != DefaultMaxWriteQueueBytes || cfg.MaxHandshaking != DefaultMaxHandshaking {
		t.Fatalf("defaults %d %d", cfg.MaxWriteQueueBytes, cfg.MaxHandshaking)
	}
	// Never below twice what makes a Conn congested.
	cfg = Config{MaxQueuedBytes: 4 << 20, MaxWriteQueueBytes: 1 << 20}
	cfg.setDefaults()
	if cfg.MaxWriteQueueBytes != 8<<20 {
		t.Fatalf("raised to %d", cfg.MaxWriteQueueBytes)
	}
}

// waitUntil polls cond until it holds, failing after testTimeout.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// A peer on a net.Conn that never reads: what queues for it is bounded,
// and the connection closed past the bound.
func TestWriteQueueCapNetConn(t *testing.T) {
	cfg := noTimers()
	cfg.MaxQueuedBytes = 1 << 10
	cfg.MaxWriteQueueBytes = 64 << 10
	c, _, rec := established(t, cfg, reserved(true, true))
	block := make([]byte, 16<<10)
	for i := 0; i < 64; i++ {
		if err := c.SendPiece(0, uint32(i)*16<<10, block); err != nil {
			break
		}
	}
	if err := recv(t, rec.closes, "close"); !errors.Is(err, fib.ErrSendQueueFull) {
		t.Fatalf("closed with %v", err)
	}
}

// The same over TCP on a fib engine: the send queue's cap closes it.
func TestWriteQueueCapTCP(t *testing.T) {
	cfg := noTimers()
	cfg.MaxQueuedBytes = 1 << 10
	cfg.MaxWriteQueueBytes = 64 << 10
	srv := NewServer(cfg)
	rec := newRecorder()
	if err := srv.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: rec}); err != nil {
		t.Fatal(err)
	}
	engine := runEngine(t, fib.Binding{Network: "tcp", Addr: "127.0.0.1:0", Handler: srv})
	addrs, err := engine.BindingAddrs(0)
	if err != nil || len(addrs) == 0 {
		t.Fatalf("no address: %v", err)
	}
	conn, err := net.DialTimeout("tcp", addrs[0].String(), testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(4 << 10)
	}
	_ = conn.SetDeadline(time.Now().Add(testTimeout))
	if _, err := conn.Write(AppendHandshake(nil, &Handshake{InfoHash: edgeIH, PeerID: [20]byte{'r'}})); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, make([]byte, HandshakeLen)); err != nil {
		t.Fatal(err)
	}
	c := recv(t, rec.handshakes, "handshake")
	// Nothing more is read: past what the kernel buffers, sends queue,
	// up to the cap. 256 MiB is far more than loopback buffers.
	block := make([]byte, 16<<10)
	for i := 0; i < 16<<10; i++ {
		if c.SendPiece(0, 0, block) != nil {
			break
		}
	}
	if err := recv(t, rec.closes, "close"); !errors.Is(err, fib.ErrSendQueueFull) {
		t.Fatalf("closed with %v", err)
	}
}

func TestBacklogged(t *testing.T) {
	cfg := noTimers()
	cfg.MaxQueuedBytes = 1000
	c, _, _ := established(t, cfg, reserved(true, true))
	if c.Backlogged() {
		t.Fatal("backlogged with nothing sent")
	}
	// Held for the batch: backlogged, not congested.
	c.Batch(func() {
		_ = c.SendExtendedHandshake(&ExtendedHandshake{Version: string(make([]byte, 2000))})
		if !c.Backlogged() || c.Congested() {
			t.Error("a batch past MaxQueuedBytes not backlogged")
		}
	})
	// Flushed to a pipe nobody reads: congested, as an extended message
	// is watched as a piece is.
	waitUntil(t, "congested", c.Congested)
	if !c.Backlogged() {
		t.Fatal("congested, not backlogged")
	}
}

func TestServerMaxHandshaking(t *testing.T) {
	cfg := noTimers()
	cfg.MaxHandshaking = 2
	srv := NewServer(cfg)
	rec := newRecorder()
	if err := srv.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: rec}); err != nil {
		t.Fatal(err)
	}
	a1, a2 := pipe(t)
	b1, b2 := pipe(t)
	ca, cb := srv.ServeConn(a1), srv.ServeConn(b1)
	if ca == nil || cb == nil || srv.Handshaking() != 2 {
		t.Fatalf("handshaking %d", srv.Handshaking())
	}
	// A third is refused, and closed.
	x1, x2 := pipe(t)
	if srv.ServeConn(x1) != nil {
		t.Fatal("third connection served")
	}
	_ = x2.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := x2.Read(make([]byte, 1)); err == nil || isTimeout(err) {
		t.Fatalf("refused connection read %v", err)
	}
	// A handshake done, and a connection closed, make room.
	p := rawPeer{t, a2}
	p.write(AppendHandshake(nil, &Handshake{InfoHash: edgeIH, PeerID: [20]byte{'r'}}))
	recv(t, rec.handshakes, "handshake")
	waitUntil(t, "handshake released", func() bool { return srv.Handshaking() == 1 })
	_ = b2.Close()
	waitUntil(t, "close released", func() bool { return srv.Handshaking() == 0 })
	if cb.Established() {
		t.Fatal("closed connection established")
	}

	// Over TCP: past the bound an accepted connection is closed at once.
	cfg.MaxHandshaking = 1
	tsrv := NewServer(cfg)
	engine := runEngine(t, fib.Binding{Network: "tcp", Addr: "127.0.0.1:0", Handler: tsrv})
	addrs, err := engine.BindingAddrs(0)
	if err != nil || len(addrs) == 0 {
		t.Fatalf("no address: %v", err)
	}
	first, err := net.DialTimeout("tcp", addrs[0].String(), testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	waitUntil(t, "first handshaking", func() bool { return tsrv.Handshaking() == 1 })
	second, err := net.DialTimeout("tcp", addrs[0].String(), testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	_ = second.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := second.Read(make([]byte, 1)); err == nil || isTimeout(err) {
		t.Fatalf("second connection read %v", err)
	}
	if tsrv.Handshaking() != 1 {
		t.Fatalf("handshaking %d", tsrv.Handshaking())
	}
}

// isTimeout reports err a deadline's expiry.
func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
