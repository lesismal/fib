//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package core

import (
	"math"
	"testing"
)

// TestGenerationWraps checks that a connection token's generation, which
// wraps after 2^32 connections, never takes the values that mark a
// listener's, the wake-up's or a UDP socket's token, whose events would
// then never reach the connection.
func TestGenerationWraps(t *testing.T) {
	e := &Engine{}
	e.nextGeneration.Store(math.MaxUint32 - 2)
	seen := 0
	for range 8 {
		token := e.newToken(7)
		if uint32(token) != 7 {
			t.Fatalf("token %#x lost its descriptor", token)
		}
		switch gen := token >> 32; gen {
		case listenerKind, wakeKind, udpKind:
			t.Fatalf("generation %d is a reserved kind", gen)
		case firstGeneration:
			seen++
		}
	}
	if seen != 1 {
		t.Fatalf("the generation came round to %d %d times, want once", firstGeneration, seen)
	}
}
