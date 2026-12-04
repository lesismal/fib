//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package turnserver

import (
	"net/netip"
	"testing"

	"github.com/lesismal/fib/webrtc/turn"
)

// TestPublicIP takes a public address, one of the server's own beside the
// relay's, and a relay's priority data, which has none, is dropped.
func TestPublicIP(t *testing.T) {
	s, err := New(Config{
		ServerConfig: turn.ServerConfig{Realm: realm, Auth: turn.StaticAuth(realm, nil)},
		RelayIP:      loopback,
		PublicIP:     netip.MustParseAddr("192.0.2.7"),
	})
	if err != nil || s.core == nil {
		t.Fatalf("New with a public address: %v", err)
	}
	(&relay{}).OnPriorityData(nil, []byte{1})
}
