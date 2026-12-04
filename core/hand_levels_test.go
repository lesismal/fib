//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import (
	"testing"
	"time"

	"github.com/lesismal/fib/taskpool"
)

// heldQueuePool returns a pool with one worker, held until release is
// called, and its queue of size queue filled, so that it turns away whatever
// is offered to it until then, and then takes queue functions at a time.
func heldQueuePool(t *testing.T, name string, queue int) (pool *taskpool.TaskPool, release func()) {
	t.Helper()
	pool = taskpool.NewAdaptive(taskpool.AdaptiveConfig{Name: name, MaxWorkers: 1, QueueSize: queue})
	held := make(chan struct{})
	running := make(chan struct{})
	if !pool.Go(func() { close(running); <-held }) {
		t.Fatal("the pool turned the first task away")
	}
	waitHand(t, running, "the first task to start")
	for i := 0; i < queue; i++ {
		if !pool.TryGo(func() {}) {
			t.Fatalf("the pool turned queued task %d away", i)
		}
	}
	released := false
	release = func() {
		if !released {
			released = true
			close(held)
		}
	}
	t.Cleanup(func() { release(); pool.Stop() })
	return pool, release
}

// waitHandQueued waits until the engine's hands keep want functions, or at
// least want when atLeast is set.
func waitHandQueued(t *testing.T, e *Engine, want int64, atLeast bool, what string) {
	t.Helper()
	deadline := time.Now().Add(handDeadline)
	for {
		n := e.Stats().HandQueued
		if n == want || atLeast && n > want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: HandQueued %d, want %d", what, n, want)
		}
		time.Sleep(time.Millisecond)
	}
}

// A loop warns as the functions waiting on it rise past the first level,
// counts a second rise within handLogEvery without logging it again, and
// leaves the level once they fall below half of it. TryHand for another pool
// goes on while they wait.
func TestHandWarnsAsTheQueueRises(t *testing.T) {
	engine := newHandEngine(t)
	free := taskpool.NewAdaptive(taskpool.AdaptiveConfig{Name: "hand-levels-free", MaxWorkers: 2, QueueSize: 16})
	defer free.Stop()
	n := handWarnAt[0] + 16
	for round := 1; round <= 2; round++ {
		full, release := heldQueuePool(t, "hand-levels", 256)
		ran := make(chan struct{}, n)
		for i := 0; i < n; i++ {
			if !engine.Hand(full, func() { ran <- struct{}{} }) {
				t.Fatal("Hand reported the engine closed")
			}
		}
		waitHandQueued(t, engine, int64(n), false, "the hands to a full pool")
		if got := engine.Stats().HandWarnings; got != uint64(round) {
			t.Fatalf("round %d: HandWarnings %d, want %d", round, got, round)
		}
		if round == 1 {
			// Another pool is not held up by what waits for the full one.
			done := make(chan struct{})
			if err := engine.TryHand(free, func() { close(done) }); err != nil {
				t.Fatalf("TryHand to a free pool while another is full: %v", err)
			}
			waitHand(t, done, "a TryHand to a free pool")
		}
		release()
		deadline := time.After(handDeadline)
		for i := 0; i < n; i++ {
			select {
			case <-ran:
			case <-deadline:
				t.Fatalf("round %d: %d of %d hands ran", round, i, n)
			}
		}
		waitHandQueued(t, engine, 0, false, "the drained hands")
	}
	if got := engine.Stats().HandMaxQueued; got < int64(n) {
		t.Fatalf("HandMaxQueued %d, want at least %d", got, n)
	}
}

// What waits on a loop that closes runs on goroutines of its own, once the
// pool it waited for has room.
func TestHandAbandonedByAClosedLoop(t *testing.T) {
	engine, err := New(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run() }()
	full, release := heldQueuePool(t, "hand-abandoned", 1)
	ran := make(chan struct{})
	if !engine.Hand(full, func() { close(ran) }) {
		t.Fatal("Hand reported the engine closed")
	}
	waitHandQueued(t, engine, 1, false, "the hand to a full pool")
	engine.Stop()
	select {
	case <-runDone:
	case <-time.After(handDeadline):
		t.Fatal("Run did not return after Stop")
	}
	_ = engine.Close()
	// The loop's retry finds it closed, and hands the function to a
	// goroutine of its own, which waits for room in the pool.
	waitHandQueued(t, engine, 0, false, "the hands of a closed loop")
	release()
	waitHand(t, ran, "the hand a closed loop gave up")
}

// TryHand on an engine that has closed reports it closed, as Hand does.
func TestTryHandAfterClose(t *testing.T) {
	engine, err := New(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run() }()
	engine.Stop()
	select {
	case <-runDone:
	case <-time.After(handDeadline):
		t.Fatal("Run did not return after Stop")
	}
	_ = engine.Close()
	pool := taskpool.NewAdaptive(taskpool.AdaptiveConfig{Name: "tryhand-closed", MaxWorkers: 1, QueueSize: 1})
	defer pool.Stop()
	if err := engine.TryHand(pool, func() { t.Error("ran after the engine closed") }); err != errLoopClosed {
		t.Fatalf("TryHand after close: %v, want errLoopClosed", err)
	}
}

// An engine with a loop of its own hands through it; one with neither a
// loop nor pollers has nothing to hand through.
func TestHandLoopChoice(t *testing.T) {
	config := DefaultConfig()
	config.EngineLoop = true
	engine, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	runEngine(t, engine)
	if engine.handLoop() != engine {
		t.Fatal("an engine with a loop of its own does not hand through it")
	}
	pool := taskpool.NewAdaptive(taskpool.AdaptiveConfig{Name: "hand-own-loop", MaxWorkers: 1, QueueSize: 4})
	defer pool.Stop()
	ran := make(chan struct{})
	if !engine.Hand(pool, func() { close(ran) }) {
		t.Fatal("Hand reported the engine closed")
	}
	waitHand(t, ran, "a hand through the engine's own loop")

	none := &Engine{noLoop: true}
	if none.Hand(pool, func() { t.Error("ran with no loop") }) {
		t.Fatal("Hand with no loop reported true")
	}
	if err := none.TryHand(pool, func() { t.Error("ran with no loop") }); err != errLoopClosed {
		t.Fatalf("TryHand with no loop: %v, want errLoopClosed", err)
	}
}
