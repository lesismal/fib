//go:build (linux || darwin || freebsd || netbsd || openbsd || dragonfly) && !race

package bufferpool

import "testing"

func TestArenaMemoryFallsBackToTheHeap(t *testing.T) {
	// A mapping of no bytes fails, so the memory is made on the heap.
	if b, mapped := arenaMemory(0); mapped || len(b) != 0 {
		t.Fatalf("arenaMemory(0): %d bytes, mapped %v", len(b), mapped)
	}
}
