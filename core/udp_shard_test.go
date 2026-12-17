//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import (
	"net"
	"sync"
	"testing"
	"time"
)

// A peer of a UDP listener has no descriptor of its own: every peer's
// datagrams arrive on the listener's socket, so its fd is -1. Its taskpool key
// is its address and port instead: constant for the peer's life, and different
// across peers, so one listener's peers spread over the pool's shards instead
// of all taking the shard the -1 descriptor picks.
func TestUDPPeerShardKey(t *testing.T) {
	const peers = 8
	const shards = 64
	var mu sync.Mutex
	openKeys := make(map[*Connection]uint32, peers)
	dataKeys := make(map[*Connection]uint32, peers)
	_, addr := startUDPServer(t, DefaultConfig(), HandlerFuncs{
		Open: func(c *Connection) {
			mu.Lock()
			openKeys[c] = c.ShardKey()
			mu.Unlock()
		},
		Data: func(c *Connection, b []byte) {
			mu.Lock()
			dataKeys[c] = c.ShardKey()
			mu.Unlock()
			_ = c.Send(b)
		},
	})
	for i := 0; i < peers; i++ {
		conn, err := net.DialUDP("udp", nil, addr)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := conn.Write([]byte("ping")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 32)
		if _, err := conn.Read(buf); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(openKeys) != peers || len(dataKeys) != peers {
		t.Fatalf("opened %d peers and heard data from %d, want %d each", len(openKeys), len(dataKeys), peers)
	}
	seen := make(map[uint32]bool, peers)
	for c, key := range openKeys {
		if got := dataKeys[c]; got != key {
			t.Errorf("peer %v: ShardKey() = %d on open, %d on data", c.RemoteAddr(), key, got)
		}
		seen[key%shards] = true
	}
	if len(seen) < 2 {
		t.Errorf("the %d peers took %d of %d shards: their keys do not spread", peers, len(seen), shards)
	}
}
