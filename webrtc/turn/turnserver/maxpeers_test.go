//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package turnserver

import (
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/webrtc/turn"
)

// TestMaxRelayPeers checks Config.MaxRelayPeers: one permission lets a
// client reach every port of the peer's address, and a relayed address
// opens connections to as many ports as the cap allows, dropping, and
// counting in Unsent, what the client sends to the rest.
func TestMaxRelayPeers(t *testing.T) {
	const most = 2
	s, addr, _ := startServer(t, fib.DefaultConfig(), Config{MaxRelayPeers: most})
	var peers []*net.UDPConn
	for range most + 2 {
		p, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		peers = append(peers, p)
	}
	u := newUDPClient(t, addr, false)
	u.do(func(c *turn.Client) { _ = c.Allocate(time.Now()) })
	select {
	case <-u.allocated:
	case err := <-u.failed:
		t.Fatal(err)
	case <-time.After(10 * time.Second):
		t.Fatal("no allocation")
	}
	buf := make([]byte, 2048)
	reached := func(p *net.UDPConn, tries int) bool {
		to := p.LocalAddr().(*net.UDPAddr).AddrPort()
		for range tries {
			u.do(func(c *turn.Client) { _ = c.SendTo(to, []byte("hi")) })
			_ = p.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			if _, _, err := p.ReadFromUDPAddrPort(buf); err == nil {
				return true
			}
		}
		return false
	}
	for i, p := range peers[:most] {
		if !reached(p, 100) {
			t.Fatalf("peer %d under the cap was not reached", i)
		}
	}
	before := s.Unsent()
	for i, p := range peers[most:] {
		if reached(p, 5) {
			t.Fatalf("peer %d past the cap was reached", most+i)
		}
	}
	if s.Unsent() == before {
		t.Fatal("what was sent past the cap was not counted")
	}
}

// TestRelayPeersCounted checks what Config.MaxRelayPeers counts: the
// peers a relay is opening for its client, and not those that reached it
// first; and that a negative cap caps nothing.
func TestRelayPeersCounted(t *testing.T) {
	r := &relay{s: &Server{cfg: Config{MaxRelayPeers: 1}}, peers: map[netip.AddrPort]*fib.Connection{}, backlog: map[netip.AddrPort][][]byte{}}
	if r.full() {
		t.Fatal("an empty relay is full")
	}
	r.peers[netip.MustParseAddrPort("127.0.0.1:9")] = nil
	if r.full() {
		t.Fatal("a peer that reached the relay first counts")
	}
	r.backlog[netip.MustParseAddrPort("127.0.0.1:10")] = nil
	if !r.full() {
		t.Fatal("a peer being opened does not count")
	}
	r.s.cfg.MaxRelayPeers = -1
	if r.full() {
		t.Fatal("a negative cap caps")
	}
}
