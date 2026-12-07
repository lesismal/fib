//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package peer

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

// countingConn is established, with a handler that counts the messages
// and never blocks the read loop.
func countingConn(t *testing.T) (*Conn, rawPeer, *atomic.Int64, chan error) {
	t.Helper()
	srv := NewServer(noTimers())
	var n atomic.Int64
	closes := make(chan error, 1)
	handshakes := make(chan *Conn, 1)
	h := &HandlerFuncs{
		Handshake: func(c *Conn) { handshakes <- c },
		Message:   func(*Conn, *Message) { n.Add(1) },
		Close: func(_ *Conn, err error) {
			select {
			case closes <- err:
			default:
			}
		},
	}
	if err := srv.AddTorrent(&Torrent{InfoHash: edgeIH, Handler: h}); err != nil {
		t.Fatal(err)
	}
	p1, p2 := pipe(t)
	c, err := srv.Open(p1, DialOptions{InfoHash: edgeIH})
	if err != nil {
		t.Fatal(err)
	}
	p := rawPeer{t, p2}
	if _, err := ParseHandshake(p.read(HandshakeLen)); err != nil {
		t.Fatal(err)
	}
	p.write(AppendHandshake(nil, &Handshake{Reserved: reserved(true, true), InfoHash: edgeIH, PeerID: [20]byte{'r'}}))
	recv(t, handshakes, "handshake")
	return c, p, &n, closes
}

// A peer allowing ever more pieces fast is kept to maxAllowedFast of them.
func TestAllowedFastBounded(t *testing.T) {
	c, p, n, _ := countingConn(t)
	const sent = 4 * maxAllowedFast
	var b []byte
	for i := range sent {
		b = AppendMessage(b, &Message{Type: MsgAllowedFast, Index: uint32(i)})
	}
	p.write(b)
	waitUntil(t, "allowed_fast messages", func() bool { return n.Load() == sent })
	c.mu.Lock()
	got := len(c.allowedFast)
	c.mu.Unlock()
	if got != maxAllowedFast {
		t.Fatalf("%d pieces allowed fast, want %d", got, maxAllowedFast)
	}
	if !c.AllowedFast(0) || c.AllowedFast(sent-1) {
		t.Fatal("the first pieces are kept, the rest ignored")
	}
}

// Extended handshakes each naming new extensions do not pile them up,
// and one naming too many is a protocol error.
func TestExtendedHandshakesBounded(t *testing.T) {
	c, p, n, closes := countingConn(t)
	const rounds = 20
	for r := range rounds {
		m := map[string]int{ExtMetadata: 3}
		for i := range 16 {
			m[fmt.Sprintf("x_%d_%d", r, i)] = 10 + i
		}
		b, err := (&ExtendedHandshake{M: m}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		p.send(&Message{Type: MsgExtended, Data: b})
	}
	waitUntil(t, "extended handshakes", func() bool { return n.Load() == rounds })
	h := c.RemoteExtensions()
	if len(h.M) > maxExtensions || len(h.M) < 17 {
		t.Fatalf("%d extensions kept, want 17 to %d", len(h.M), maxExtensions)
	}
	if h.ID(ExtMetadata) != 3 || h.M[fmt.Sprintf("x_%d_0", rounds-1)] != 10 {
		t.Fatal("the latest handshake's extensions are not all kept")
	}

	m := map[string]int{}
	for i := range maxExtensions + 1 {
		m[fmt.Sprintf("y%d", i)] = 1
	}
	b, err := (&ExtendedHandshake{M: m}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	p.send(&Message{Type: MsgExtended, Data: b})
	if err := recv(t, closes, "close"); !errors.Is(err, ErrProtocol) {
		t.Fatalf("handshake of %d extensions: %v", len(m), err)
	}
}
