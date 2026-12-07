package sidepool

import (
	"slices"
	"testing"
	"time"

	"github.com/lesismal/fib/internal/poolsize"
)

// Each pool is built once, on first use, and stays the same pool after; Go
// runs its function on the client pool.
func TestPools(t *testing.T) {
	for name, get := range map[string]func() any{
		"Client":    func() any { return Client() },
		"Handshake": func() any { return Handshake() },
		"File":      func() any { return File() },
	} {
		if p := get(); p == nil || p != get() {
			t.Errorf("%s() = %v, then %v", name, p, get())
		}
	}
	if Client() == Handshake() || Client() == File() || Handshake() == File() {
		t.Error("two pools are the same")
	}
	ran := make(chan struct{})
	Go(func() { close(ran) })
	select {
	case <-ran:
	case <-time.After(10 * time.Second):
		t.Fatal("Go did not run its function")
	}
}

// Configure sizes a pool not built yet, Current and Custom report it, and a
// pool already built keeps its size and is reported as kept.
func TestConfigure(t *testing.T) {
	t.Cleanup(func() {
		configMu.Lock()
		configured = Sizing{}
		configMu.Unlock()
	})
	def := DefaultSizing()
	if def.Handshake.Workers <= 0 || def.Notify.Queue != notifyQueue {
		t.Fatalf("DefaultSizing() = %+v", def)
	}
	// The pools that hold a task per connection at most have room for one of
	// every connection the process can hold.
	q := poolsize.Detect().ConnQueue()
	for name, size := range map[string]PoolSize{"client": def.Client, "handshake": def.Handshake, "file": def.File, "flush": def.Flush} {
		if size.Queue != q {
			t.Errorf("DefaultSizing() %s queue = %d, want the connection bound %d", name, size.Queue, q)
		}
	}
	Notify() // built now, with the default
	// TestPools builds the client, handshake and file pools; nothing here
	// builds the flush pool.
	if flush.built != (PoolSize{}) {
		t.Skip("fib-flush was built by an earlier test")
	}
	kept := Configure(Sizing{Flush: PoolSize{Workers: 7, Queue: 5}, Notify: PoolSize{Workers: 3}})
	if !slices.Equal(kept, []string{"fib-notify"}) {
		t.Fatalf("kept %v, want [fib-notify]", kept)
	}
	cur := Current()
	if cur.Flush != (PoolSize{Workers: 7, Queue: 5}) {
		t.Fatalf("Current().Flush = %+v, want 7 workers and a queue of 5", cur.Flush)
	}
	if cur.Notify != def.Notify {
		t.Fatalf("Current().Notify = %+v, want the size it was built with, %+v", cur.Notify, def.Notify)
	}
	if got := Custom(); !slices.Equal(got, []string{"fib-flush"}) {
		t.Fatalf("Custom() = %v, want [fib-flush]", got)
	}
}
