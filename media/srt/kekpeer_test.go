package srt

import (
	"net/netip"
	"testing"
	"time"
)

// TestKEKPerPeer checks that one peer takes at most a kekPeerShare-th of
// a listener's key derivations, so that another still gets them, that an
// IPv6 peer is bounded by its /64, and that the peers' buckets are
// bounded.
func TestKEKPerPeer(t *testing.T) {
	const rate = 20
	d := newKEKDeriver(rate)
	now := time.Unix(1_700_000_000, 0)
	salt := byte(0)
	derive := func(peer netip.Addr) error {
		salt++
		km, err := newKeyMaterial(newRand(salt), 16)
		if err != nil {
			t.Fatal(err)
		}
		_, err = d.kek(km, "0123456789abc", peer, now)
		return err
	}
	a, b := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	for i := range rate {
		err := derive(a)
		if want := i < rate/kekPeerShare; (err == nil) != want {
			t.Fatalf("derivation %d of one peer: %v", i, err)
		}
	}
	if err := derive(b); err != nil {
		t.Fatalf("another peer: %v", err)
	}
	// Two addresses of one /64 share a bucket.
	c1, c2 := netip.MustParseAddr("2001:db8::1"), netip.MustParseAddr("2001:db8::2")
	if derive(c1) != nil || derive(c2) != nil || derive(c1) != errKEKBusy {
		t.Fatal("an IPv6 /64 not bounded as one peer")
	}
	// The peer's tokens come back with time.
	now = now.Add(time.Second)
	if err := derive(a); err != nil {
		t.Fatal(err)
	}

	// The buckets are bounded: once full, idle ones are swept, and a new
	// peer without room is bounded by the overall rate alone.
	d = newKEKDeriver(0)
	d.rate, d.tokens, d.peerRate = 1e9, 1e9, 1
	for i := range kekPeerCap {
		d.peers[netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)})] = &kekBucket{last: now}
	}
	if derive(a) != nil || len(d.peers) != kekPeerCap || d.peers[a] != nil {
		t.Fatalf("a new peer past the cap: %d buckets", len(d.peers))
	}
	now = now.Add(2 * time.Second)
	if derive(a) != nil || len(d.peers) != 1 || d.peers[a] == nil {
		t.Fatalf("idle buckets not swept: %d buckets", len(d.peers))
	}
}
