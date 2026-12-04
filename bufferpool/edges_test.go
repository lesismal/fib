package bufferpool

import (
	"runtime/debug"
	"testing"
	"time"
)

func TestArenaEdges(t *testing.T) {
	withMemory(t, 512<<20) // a 64 MiB default arena
	a, err := NewArena(nil, ArenaMapped)
	if err != nil {
		t.Fatal(err)
	}
	if a.Bytes() == 0 || a.Bytes() > DefaultArenaBytes() {
		t.Fatalf("the default arena: %d bytes, default %d", a.Bytes(), DefaultArenaBytes())
	}
	if a.Slots(0) != 0 || a.Slots(MaxSize+1) != 0 || a.Free(0) != 0 || a.Free(MaxSize+1) != 0 {
		t.Fatal("Slots or Free of a size no class serves")
	}
	// Releasing an arena still in use does nothing.
	a.release()
	if a.Released() {
		t.Fatal("an active arena was released")
	}
}

// An arena whose per-P stacks cannot be reached, as when GOMAXPROCS grew past
// them, goes to the shared stacks both ways.
func TestArenaWithoutPerPStacks(t *testing.T) {
	a := newArena(t, map[int]int{1024: magSize})
	a.local = nil
	b := a.Get(1024)
	if !a.holds(b) {
		t.Fatal("Get did not take from the arena")
	}
	a.Put(b)
	if a.Free(1024) != magSize {
		t.Fatalf("free %d", a.Free(1024))
	}
}

func TestArenaPutOfASlotOfAnotherClass(t *testing.T) {
	a := newArena(t, map[int]int{64: 32, 1024: 2})
	// A slice at the 64 B class's start, with the capacity of a 1 KiB slot:
	// the 1 KiB class starts past it.
	a.Put(a.mem[0:1024:1024])
	if a.Lost() != 1 {
		t.Fatalf("lost %d", a.Lost())
	}
}

func TestRetiringArenaEdges(t *testing.T) {
	a := newArena(t, map[int]int{1024: 2})
	a.state.Store(arenaRetiring)
	a.putLost()
	if a.Lost() != 1 {
		t.Fatalf("lost %d", a.Lost())
	}
	var out [2]uint32
	if n := a.takeFresh(classUp(1024), out[:]); n != 0 {
		t.Fatalf("a retiring arena handed out %d fresh slots", n)
	}
	a.state.Store(arenaActive)
}

// takeFresh finds the class used up once it holds the lock, by a call that
// took the last slots while it waited.
func TestArenaTakeFreshLosesTheRace(t *testing.T) {
	a := newArena(t, map[int]int{1024: 2})
	c := &a.cls[classUp(1024)]
	c.freshMu.Lock()
	done := make(chan int, 1)
	go func() {
		var out [2]uint32
		done <- a.takeFresh(classUp(1024), out[:])
	}()
	time.Sleep(20 * time.Millisecond) // let it pass the unlocked check
	c.fresh.Store(uint64(c.count))
	c.freshMu.Unlock()
	select {
	case n := <-done:
		if n != 0 {
			t.Fatalf("takeFresh handed out %d slots of a used up class", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("takeFresh did not return")
	}
}

func TestRetiredArenaEdges(t *testing.T) {
	removeRetired(&Arena{}) // with none retired, or not this one
	a := newArena(t, map[int]int{1024: 2})
	b := a.Get(1024)
	a.retire()
	a.retire() // a second retire does nothing
	if putRetired(make([]byte, 10)) || putRetired(make([]byte, MaxSize+1)) {
		t.Fatal("putRetired took a buffer no class serves")
	}
	if !putRetired(b) {
		t.Fatal("putRetired did not take the retired arena's slot")
	}
	waitFor(t, "the retired arena's release", a.Released)
}

func TestPutOfABufferNoClassServesWithAnArena(t *testing.T) {
	a := newArena(t, map[int]int{1024: 1})
	SetAllocator(a)
	t.Cleanup(func() { SetAllocator(nil) })
	Put(make([]byte, 10))
	Put(make([]byte, MaxSize+1))
	if a.Lost() != 0 || a.Free(1024) != 1 {
		t.Fatalf("lost %d free %d", a.Lost(), a.Free(1024))
	}
}

func TestSetRetainedForNegative(t *testing.T) {
	saved := retainFor.Load()
	t.Cleanup(func() { retainFor.Store(saved) })
	SetRetainedFor(-time.Second)
	if retainFor.Load() != 0 {
		t.Fatalf("retainFor %d", retainFor.Load())
	}
}

func TestMemoryLimitFollowsGOMEMLIMIT(t *testing.T) {
	saved := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(saved) })
	const soft = 3 << 20
	debug.SetMemoryLimit(soft)
	if got := memoryLimit(); got != soft {
		t.Fatalf("memoryLimit %d, want the soft limit %d", got, soft)
	}
}
