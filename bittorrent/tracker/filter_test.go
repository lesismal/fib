//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package tracker

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"testing"
	"time"
)

// Filter judges every address of a UDP tracker, an unspecified one as the
// loopback it reaches, before anything is sent: a refused tracker fails with
// ErrFiltered, and a name's first granted address is the one used.
func TestUDPClientFilter(t *testing.T) {
	var mu sync.Mutex
	var sent []netip.AddrPort
	var asked []netip.AddrPort
	refuseLoopback := func(a netip.AddrPort) bool {
		mu.Lock()
		asked = append(asked, a)
		mu.Unlock()
		return !a.Addr().IsLoopback()
	}
	c := NewUDPClient(UDPClientConfig{
		Send: func(to netip.AddrPort, _ []byte) error {
			mu.Lock()
			sent = append(sent, to)
			mu.Unlock()
			return nil
		},
		Retransmits: -1,
		Timeout:     10 * time.Millisecond,
		Filter:      refuseLoopback,
		LookupNetIP: func(context.Context, string, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("192.0.2.1")}, nil
		},
	})
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, u := range []string{"udp://127.0.0.1:6969/announce", "udp://0.0.0.0:6969/announce", "udp://[::1]:6969"} {
		if _, err := c.Announce(ctx, u, &AnnounceRequest{}); !errors.Is(err, ErrFiltered) {
			t.Fatalf("%s: %v", u, err)
		}
	}
	mu.Lock()
	if len(sent) != 0 {
		t.Fatalf("sent to %v", sent)
	}
	if len(asked) != 3 || asked[1] != netip.MustParseAddrPort("127.0.0.1:6969") {
		t.Fatalf("asked about %v", asked)
	}
	mu.Unlock()

	to, _, err := c.resolve(ctx, "udp://tracker.example:6969/announce")
	if err != nil || to != netip.MustParseAddrPort("192.0.2.1:6969") {
		t.Fatalf("resolved to %v, %v", to, err)
	}
}
