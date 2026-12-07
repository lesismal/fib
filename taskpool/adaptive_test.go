package taskpool

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// blocker is a set of tasks that hold their worker until released, recording
// how many ran at once.
type blocker struct {
	release chan struct{}
	opened  sync.Once
	running atomic.Int64
	peak    atomic.Int64
	done    sync.WaitGroup
}

func newBlocker() *blocker { return &blocker{release: make(chan struct{})} }

// open releases the tasks. Tests also defer it, so that a failure does not
// leave the pool's Stop waiting on tasks that can never finish.
func (b *blocker) open() { b.opened.Do(func() { close(b.release) }) }

func (b *blocker) task() func() {
	b.done.Add(1)
	return func() {
		defer b.done.Done()
		current := b.running.Add(1)
		for old := b.peak.Load(); current > old && !b.peak.CompareAndSwap(old, current); old = b.peak.Load() {
		}
		<-b.release
		b.running.Add(-1)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// A pool NewWithMode builds has a floor of zero: it starts no worker until
// work arrives.
func TestAdaptiveDefaultFloorIsZero(t *testing.T) {
	tp := NewWithMode("test", ModeAdaptive, 64, 16)
	defer tp.Stop()
	if got := tp.Workers(); got != 0 {
		t.Fatalf("Workers() = %d right after NewWithMode, want 0", got)
	}
	done := make(chan struct{})
	tp.Go(func() { close(done) })
	<-done
}

func TestAdaptiveStartsAtFloor(t *testing.T) {
	tp := NewAdaptive(AdaptiveConfig{Name: "test", MinWorkers: 5, MaxWorkers: 64, QueueSize: 64})
	defer tp.Stop()
	if got := tp.Workers(); got != 5 {
		t.Fatalf("Workers() = %d right after NewAdaptive, want the floor of 5", got)
	}
}

// Tasks that arrive while every worker is busy start new workers, so they run
// alongside the others instead of waiting behind them, up to the ceiling and
// never past it.
func TestAdaptiveGrowsToCeilingAndNoFurther(t *testing.T) {
	const ceiling = 16
	tp := NewAdaptive(AdaptiveConfig{Name: "test", MinWorkers: 1, MaxWorkers: ceiling, QueueSize: 64})
	defer tp.Stop()
	b := newBlocker()
	defer b.open()
	for i := 0; i < 3*ceiling; i++ {
		if !tp.Go(b.task()) {
			t.Fatal("task rejected before Stop")
		}
	}
	waitFor(t, "the pool to reach its ceiling", func() bool { return b.running.Load() == ceiling })
	if got := tp.Workers(); got != ceiling {
		t.Fatalf("Workers() = %d under load, want %d", got, ceiling)
	}
	b.open()
	b.done.Wait()
	if got := b.peak.Load(); got != ceiling {
		t.Fatalf("peak concurrency = %d, want %d", got, ceiling)
	}
}

// Workers the load no longer needs are retired, a half at a time, until the
// pool is back at its floor, and never below it.
func TestAdaptiveShrinksBackToFloor(t *testing.T) {
	const floor, ceiling = 2, 32
	tp := NewAdaptive(AdaptiveConfig{Name: "test", MinWorkers: floor, MaxWorkers: ceiling, QueueSize: 64,
		ShrinkInterval: 10 * time.Millisecond})
	defer tp.Stop()
	b := newBlocker()
	defer b.open()
	for i := 0; i < ceiling; i++ {
		tp.Go(b.task())
	}
	waitFor(t, "the burst to run", func() bool { return b.running.Load() == ceiling })
	b.open()
	b.done.Wait()
	waitFor(t, "the pool to shrink to its floor", func() bool { return tp.Workers() == floor })
	time.Sleep(50 * time.Millisecond)
	if got := tp.Workers(); got != floor {
		t.Fatalf("Workers() = %d after idling at the floor, want %d", got, floor)
	}
}

// A floor of zero lets an idle pool retire every worker, and work arriving
// afterwards starts them again.
func TestAdaptiveZeroFloorRestartsWorkers(t *testing.T) {
	tp := NewAdaptive(AdaptiveConfig{Name: "test", MinWorkers: 0, MaxWorkers: 4, QueueSize: 16,
		ShrinkInterval: 10 * time.Millisecond})
	defer tp.Stop()
	var ran atomic.Int64
	for i := 0; i < 8; i++ {
		tp.Go(func() { ran.Add(1) })
	}
	waitFor(t, "the first tasks to run", func() bool { return ran.Load() == 8 })
	waitFor(t, "every worker to retire", func() bool { return tp.Workers() == 0 })
	done := make(chan struct{})
	tp.Go(func() { close(done) })
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a task submitted to a pool with no workers never ran")
	}
}

func TestAdaptiveResize(t *testing.T) {
	tp := NewAdaptive(AdaptiveConfig{Name: "test", MinWorkers: 1, MaxWorkers: 8, QueueSize: 64,
		ShrinkInterval: 10 * time.Millisecond})
	defer tp.Stop()

	// Raising the floor starts workers at once.
	if !tp.Resize(6, 8) {
		t.Fatal("Resize refused on an adaptive pool")
	}
	if got := tp.Workers(); got != 6 {
		t.Fatalf("Workers() = %d after raising the floor to 6", got)
	}

	// Raising the ceiling lets the load grow the pool past the old one.
	tp.Resize(1, 24)
	b := newBlocker()
	defer b.open()
	for i := 0; i < 24; i++ {
		tp.Go(b.task())
	}
	waitFor(t, "the pool to grow to the new ceiling", func() bool { return b.running.Load() == 24 })

	// Lowering the ceiling under load retires the busy workers over it as
	// they finish, and the queued tasks then run within the new ceiling.
	tp.Resize(1, 4)
	b2 := newBlocker()
	defer b2.open()
	for i := 0; i < 16; i++ {
		tp.Go(b2.task())
	}
	b.open()
	b.done.Wait()
	waitFor(t, "the pool to drop to the lowered ceiling", func() bool { return tp.Workers() <= 4 })
	waitFor(t, "queued tasks to start", func() bool { return b2.running.Load() == 4 })
	b2.open()
	b2.done.Wait()
	if got := b2.peak.Load(); got > 4 {
		t.Fatalf("peak concurrency after lowering the ceiling = %d, want at most 4", got)
	}
}

func TestResizeRefusedByOtherModes(t *testing.T) {
	for _, mode := range []Mode{ModeElastic, ModeInline} {
		tp := NewWithMode("test", mode, 4, 4)
		if tp.Resize(1, 8) {
			t.Errorf("%v pool accepted Resize", mode)
		}
		tp.Stop()
	}
}

func TestAdaptiveRejectsBadRange(t *testing.T) {
	for _, r := range [][2]int{{-1, 4}, {5, 4}, {0, 0}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("range %v accepted", r)
				}
			}()
			NewAdaptive(AdaptiveConfig{Name: "test", MinWorkers: r[0], MaxWorkers: r[1], QueueSize: 4}).Stop()
		}()
	}
}

// Growth and retirement race submissions constantly under a short interval.
// Every task must still run exactly once, and Stop must drain them.
func TestAdaptiveEachTaskRunsOnceWhileResizing(t *testing.T) {
	tp := NewAdaptive(AdaptiveConfig{Name: "test", MinWorkers: 0, MaxWorkers: 64, QueueSize: 32,
		ShrinkInterval: time.Millisecond})
	const producers, perProducer = 8, 2000
	var counts [producers * perProducer]atomic.Int64
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			batch := make([]Task, 0, 16)
			for i := 0; i < perProducer; i++ {
				index := base + i
				task := taskFunc(func() { counts[index].Add(1) })
				if i%3 == 0 {
					if !tp.GoTask(task) {
						t.Errorf("task %d rejected", index)
					}
					continue
				}
				batch = append(batch, task)
				if len(batch) == cap(batch) {
					if n := tp.GoTasks(batch); n != len(batch) {
						t.Errorf("batch accepted %d of %d", n, len(batch))
					}
					batch = batch[:0]
				}
				if i%500 == 0 {
					time.Sleep(2 * time.Millisecond)
				}
			}
			if n := tp.GoTasks(batch); n != len(batch) {
				t.Errorf("batch accepted %d of %d", n, len(batch))
			}
		}(p * perProducer)
	}
	stopResizing := make(chan struct{})
	resized := make(chan struct{})
	go func() {
		defer close(resized)
		for i := 0; ; i++ {
			select {
			case <-stopResizing:
				return
			default:
			}
			tp.Resize(i%4, 8+i%57)
			time.Sleep(500 * time.Microsecond)
		}
	}()
	wg.Wait()
	close(stopResizing)
	<-resized
	tp.Stop()
	for i := range counts {
		if got := counts[i].Load(); got != 1 {
			t.Fatalf("task %d ran %d times", i, got)
		}
	}
	if got := tp.Workers(); got != 0 {
		t.Fatalf("Workers() = %d after Stop", got)
	}
}

// Submissions of every shape race resizes and a shrink interval short enough
// to retire workers between them, on queues small enough to fill. Every task
// must run, none may be left queued behind parked workers, and Stop must
// return.
func TestAdaptiveNeverStrandsATask(t *testing.T) {
	deadline := time.Now().Add(2 * time.Second)
	for iter := 0; time.Now().Before(deadline); iter++ {
		rng := rand.New(rand.NewPCG(uint64(iter), 1))
		ceiling := 1 + rng.IntN(40)
		tp := NewAdaptive(AdaptiveConfig{Name: "test", MinWorkers: rng.IntN(ceiling + 1), MaxWorkers: ceiling,
			QueueSize: 1 + rng.IntN(8), ShrinkInterval: time.Millisecond})
		var ran, want atomic.Int64
		stopResizing := make(chan struct{})
		resized := make(chan struct{})
		go func() {
			defer close(resized)
			for i := 0; ; i++ {
				select {
				case <-stopResizing:
					return
				default:
				}
				m := 1 + i%40
				tp.Resize(i%(m+1), m)
				time.Sleep(time.Duration(i%200) * time.Microsecond)
			}
		}()
		var producers sync.WaitGroup
		for g := 0; g < 4; g++ {
			producers.Add(1)
			go func(seed uint64) {
				defer producers.Done()
				rng := rand.New(rand.NewPCG(seed, 2))
				for i := 0; i < 200; i++ {
					block := rng.IntN(10) == 0
					run := func() {
						if block {
							time.Sleep(20 * time.Microsecond)
						}
						ran.Add(1)
					}
					if rng.IntN(2) == 0 {
						want.Add(1)
						tp.Go(run)
					} else {
						tasks := make([]Task, 1+rng.IntN(6))
						for j := range tasks {
							tasks[j] = taskFunc(run)
						}
						want.Add(int64(len(tasks)))
						tp.GoTasks(tasks)
					}
				}
			}(uint64(iter*4 + g))
		}
		producers.Wait()
		close(stopResizing)
		<-resized
		waitFor(t, "every task to run", func() bool { return ran.Load() == want.Load() })
		stopped := make(chan struct{})
		go func() { tp.Stop(); close(stopped) }()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatalf("iteration %d: Stop did not return", iter)
		}
		if budget := &tp.backend.(*adaptiveBackend).budget; budget.extra.Load() != 0 || budget.firsts.Load() != 0 {
			t.Fatalf("iteration %d: the budget still counts %d first and %d further workers after Stop",
				iter, budget.firsts.Load(), budget.extra.Load())
		}
	}
}

// shardedAdaptive builds an adaptive pool of two shards or more, skipping the
// test where GOMAXPROCS is too low to shard it.
func shardedAdaptive(t *testing.T, config AdaptiveConfig) (*TaskPool, *adaptiveBackend) {
	t.Helper()
	config.Name = "test"
	tp := NewAdaptive(config)
	b := tp.backend.(*adaptiveBackend)
	if len(b.shards) < 2 {
		tp.Stop()
		t.Skip("GOMAXPROCS too low to shard")
	}
	return tp, b
}

// A batch lands on one shard. Its tasks run on the workers parked on the
// other shards once the ceiling will not start more, rather than queueing
// behind the shard's own.
func TestAdaptiveShardAdoptsParkedWorkers(t *testing.T) {
	tp, b := shardedAdaptive(t, AdaptiveConfig{MinWorkers: 16, MaxWorkers: 16, QueueSize: 64})
	defer tp.Stop()
	// A worker is adopted once it has parked; the floor starts them at once,
	// but they park in their own time.
	waitFor(t, "the floor's workers to park", func() bool {
		parked := int32(0)
		for _, p := range b.shards {
			parked += p.idleCount.Load()
		}
		return parked == 16
	})
	blocker := newBlocker()
	defer blocker.open()
	tasks := make([]Task, 12)
	for i := range tasks {
		tasks[i] = taskFunc(blocker.task())
	}
	tp.GoTasks(tasks)
	waitFor(t, "every task of the batch to run", func() bool { return blocker.running.Load() == 12 })
	if got := tp.Workers(); got > 16 {
		t.Fatalf("Workers() = %d, over the ceiling of 16", got)
	}
	if excess := b.budget.excess(); excess > 0 {
		t.Fatalf("%d workers over the ceiling", excess)
	}
	blocker.open()
	blocker.done.Wait()
}

// One shard grows past its share of the ceiling when the others need none of
// it, and the shards together still stay within it.
func TestAdaptiveShardsShareTheCeiling(t *testing.T) {
	tp, _ := shardedAdaptive(t, AdaptiveConfig{MaxWorkers: 16, QueueSize: 64})
	defer tp.Stop()
	blocker := newBlocker()
	defer blocker.open()
	tasks := make([]Task, 12)
	for i := range tasks {
		tasks[i] = taskFunc(blocker.task())
	}
	tp.GoTasks(tasks)
	waitFor(t, "a shard to grow past its share", func() bool { return blocker.running.Load() == 12 })
	for i := 0; i < 40; i++ {
		tp.Go(blocker.task())
	}
	time.Sleep(50 * time.Millisecond)
	if got := tp.Workers(); got > 16 {
		t.Fatalf("Workers() = %d, over the ceiling of 16", got)
	}
	blocker.open()
	blocker.done.Wait()
	if peak := blocker.peak.Load(); peak > 16 {
		t.Fatalf("%d tasks ran at once, over the ceiling of 16", peak)
	}
}

// A shard that has taken the whole ceiling leaves no room for another
// shard's first worker: tasks that block on every shard still run no more at
// once than MaxWorkers.
func TestAdaptiveBusyShardLeavesRoomForTheOthers(t *testing.T) {
	tp, b := shardedAdaptive(t, AdaptiveConfig{MaxWorkers: 16, QueueSize: 64})
	defer tp.Stop()
	blocker := newBlocker()
	defer blocker.open()
	for i := 0; i < 16; i++ {
		b.shards[0].submit(taskFunc(blocker.task()))
	}
	waitFor(t, "the first shard's tasks to start", func() bool { return blocker.running.Load() >= 15 })
	for _, p := range b.shards[1:] {
		p.submit(taskFunc(blocker.task()))
	}
	waitFor(t, "every shard's tasks to start", func() bool { return blocker.running.Load() >= 16 })
	time.Sleep(50 * time.Millisecond)
	if got := tp.Workers(); got > 16 {
		t.Fatalf("Workers() = %d, over the ceiling of 16", got)
	}
	if running := blocker.running.Load(); running > 16 {
		t.Fatalf("%d tasks run at once, over the ceiling of 16", running)
	}
	blocker.open()
	blocker.done.Wait()
}

// Submissions race Stop, which must not return before every task it let in
// has run: a submission queues without the lock, so it may still be
// publishing its task when Stop has already turned new ones away.
func TestAdaptiveStopRunsEveryAcceptedTask(t *testing.T) {
	for round := 0; round < 50; round++ {
		tp := NewAdaptive(AdaptiveConfig{MaxWorkers: 32, QueueSize: 16})
		var accepted, ran atomic.Int64
		var wg sync.WaitGroup
		for s := 0; s < 4; s++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 2000; i++ {
					if !tp.Go(func() { ran.Add(1) }) {
						return
					}
					accepted.Add(1)
				}
			}()
		}
		time.Sleep(time.Duration(round%5) * 100 * time.Microsecond)
		tp.Stop()
		got := ran.Load()
		wg.Wait()
		if want := accepted.Load(); got != want {
			t.Fatalf("round %d: Stop returned with %d of %d accepted tasks run", round, got, want)
		}
	}
}

// A submission from a P whose shard has work queued and no parked worker goes
// to a shard that has one.
func TestAdaptivePickPrefersAnIdleShard(t *testing.T) {
	tp, b := shardedAdaptive(t, AdaptiveConfig{MinWorkers: 16, MaxWorkers: 16, QueueSize: 64})
	defer tp.Stop()
	waitFor(t, "the floor's workers to park", func() bool {
		parked := int32(0)
		for _, p := range b.shards {
			parked += p.idleCount.Load()
		}
		return parked == 16
	})
	// Hold shard 0's parked workers aside, as if every one of them were busy,
	// with a task queued behind them.
	busy := b.shards[0]
	busy.mu.Lock()
	var held []*adaptiveWorker
	for w := busy.popIdleLocked(); w != nil; w = busy.popIdleLocked() {
		held = append(held, w)
	}
	busy.ring.push(taskFunc(func() {}))
	busy.mu.Unlock()
	defer func() {
		// Send them back to their queue, to run the task and park again.
		for _, w := range held {
			busy.waking.Add(1)
			w.wake <- busy.index
		}
	}()
	for i := 0; i < 100; i++ {
		if b.pick() == busy {
			t.Fatal("a submission was sent to a shard with work queued and no parked worker")
		}
	}
}

// A submission whose shard is full goes to another shard with room rather
// than wait, and TryGo turns a task away only once every shard's queue is
// full: with every worker held, a submission to a full shard returns at once
// with its task queued elsewhere, and once TryGo first says no, no shard has
// a free cell left.
func TestAdaptiveFullShardSpillsToTheOthers(t *testing.T) {
	const workers = 16
	tp, b := shardedAdaptive(t, AdaptiveConfig{MaxWorkers: workers, QueueSize: 64})
	blocker := newBlocker()
	defer func() {
		blocker.open()
		tp.Stop()
	}()
	for i := 0; i < workers; i++ {
		if !tp.Go(blocker.task()) {
			t.Fatal("Go turned a task away from a running pool")
		}
	}
	waitFor(t, "every worker to hold a task", func() bool { return blocker.running.Load() == workers })

	full := b.shards[0]
	for full.ring.len() < int(full.ring.limit) {
		if !full.trySubmit(taskFunc(blocker.task())) {
			blocker.done.Done()
			break
		}
	}
	if full.ring.len() < int(full.ring.limit) {
		t.Fatalf("shard 0 holds %d of %d with every worker held", full.ring.len(), full.ring.limit)
	}

	submitted := make(chan bool, 1)
	go func() { submitted <- full.submit(taskFunc(blocker.task())) }()
	select {
	case ok := <-submitted:
		if !ok {
			t.Fatal("a submission to a full shard was turned away while others had room")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("a submission to a full shard waited for room while others had it\n%s", adaptiveState(tp))
	}

	accepted := 0
	for {
		task := blocker.task()
		if !tp.TryGo(task) {
			blocker.done.Done()
			break
		}
		if accepted++; accepted > 64 {
			t.Fatalf("TryGo took %d tasks past a queue of 64", accepted)
		}
	}
	for i, p := range b.shards {
		if n, limit := p.ring.len(), int(p.ring.limit); n < limit {
			t.Fatalf("TryGo turned a task away while shard %d held %d of %d", i, n, limit)
		}
	}
	if running := blocker.running.Load(); running != workers {
		t.Fatalf("%d tasks running, want the %d workers' own", running, workers)
	}
}

// Many submitters waiting for room on a small queue all get their tasks in,
// each run once, and the pool keeps its workers busy while they wait: a
// submitter waiting for room once stood between the workers and the shard's
// lock, which left the queue empty while they waited for it.
func TestAdaptiveManySubmittersWaitingForRoom(t *testing.T) {
	const submitters, perSubmitter = 2000, 20
	tp := NewAdaptive(AdaptiveConfig{MaxWorkers: 8, QueueSize: 16})
	defer tp.Stop()
	var counts [submitters * perSubmitter]atomic.Int32
	// The submitters count what was turned away rather than report it, since
	// after a timeout Stop turns them away once the test has returned.
	var rejected atomic.Int32
	var submitted, ran sync.WaitGroup
	ran.Add(len(counts))
	for s := 0; s < submitters; s++ {
		submitted.Add(1)
		go func() {
			defer submitted.Done()
			for i := 0; i < perSubmitter; i++ {
				index := s*perSubmitter + i
				if !tp.Go(func() { counts[index].Add(1); ran.Done() }) {
					rejected.Add(1)
					ran.Done()
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { submitted.Wait(); ran.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		run := 0
		for i := range counts {
			run += int(counts[i].Load())
		}
		t.Fatalf("submitters waiting for room did not all get their tasks in: %d of %d ran\n%s", run, len(counts), adaptiveState(tp))
	}
	if n := rejected.Load(); n > 0 {
		t.Fatalf("%d tasks rejected before Stop", n)
	}
	for i := range counts {
		if got := counts[i].Load(); got != 1 {
			t.Fatalf("task %d ran %d times", i, got)
		}
	}
}

// Stop turns away the submitters waiting for room at once, without waiting
// for the tasks that hold the workers, and runs every task it accepted.
func TestAdaptiveStopReleasesSubmittersWaitingForRoom(t *testing.T) {
	b := newBlocker()
	defer b.open()
	tp := NewAdaptive(AdaptiveConfig{MaxWorkers: 2, QueueSize: 2})
	var accepted, rejected atomic.Int64
	var submitted sync.WaitGroup
	for s := 0; s < 64; s++ {
		submitted.Add(1)
		task := b.task()
		go func() {
			defer submitted.Done()
			if tp.Go(task) {
				accepted.Add(1)
			} else {
				rejected.Add(1)
				b.done.Done()
			}
		}()
	}
	waitFor(t, "the workers to hold their tasks", func() bool { return b.running.Load() == 2 })
	waitFor(t, "the queue to fill", func() bool { queued, size := tp.Queued(); return queued >= size })
	stopped := make(chan struct{})
	go func() { tp.Stop(); close(stopped) }()
	released := make(chan struct{})
	go func() { submitted.Wait(); close(released) }()
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop left submitters waiting for room")
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned while accepted tasks were still held")
	default:
	}
	if rejected.Load() == 0 {
		t.Fatal("no submitter waiting for room was turned away")
	}
	b.open()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return once the tasks were released")
	}
	b.done.Wait()
	if got := b.peak.Load(); got > 2 {
		t.Fatalf("%d tasks ran at once in a pool of 2 workers", got)
	}
}

// adaptiveState describes an adaptive pool's shards, and where its
// goroutines wait, for a test that found it stalled.
func adaptiveState(tp *TaskPool) string {
	var b strings.Builder
	backend := tp.backend.(*adaptiveBackend)
	fmt.Fprintf(&b, "budget extra %d\n", backend.budget.extra.Load())
	for i, p := range backend.shards {
		p.mu.Lock()
		idle := len(p.idle)
		p.mu.Unlock()
		p.waitMu.Lock()
		waiters := len(p.waiters)
		p.waitMu.Unlock()
		fmt.Fprintf(&b, "shard %d: queued %d/%d workers %d idle %d/%d waking %d roomWaiting %d waiters %d submitting %d\n",
			i, p.ring.len(), p.ring.limit, p.workers.Load(), p.idleCount.Load(), idle, p.waking.Load(),
			p.roomWaiting.Load(), waiters, p.submitting.Load())
	}
	// Goroutines grouped by the taskpool frames they stand in.
	buf := make([]byte, 64<<20)
	buf = buf[:runtime.Stack(buf, true)]
	where := map[string]int{}
	for _, g := range strings.Split(string(buf), "\n\n") {
		lines := strings.Split(g, "\n")
		if len(lines) == 0 {
			continue
		}
		state := lines[0]
		if i := strings.Index(state, "["); i >= 0 {
			state = state[i:]
			if j := strings.Index(state, ","); j >= 0 {
				state = state[:j] + "]"
			}
		}
		var frames []string
		for _, l := range lines[1:] {
			if strings.HasPrefix(l, "\t") {
				l = strings.TrimSpace(l)
				if i := strings.LastIndex(l, "/"); i >= 0 {
					l = l[i+1:]
				}
				if i := strings.Index(l, " +"); i >= 0 {
					l = l[:i]
				}
				if strings.HasPrefix(l, "adaptive.go") || strings.HasPrefix(l, "ring.go") || strings.HasPrefix(l, "taskpool.go") {
					frames = append(frames, l)
				}
			}
		}
		if len(frames) > 0 {
			where[state+" "+strings.Join(frames, " < ")]++
		}
	}
	keys := make([]string, 0, len(where))
	for k := range where {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&b, "%5d %s\n", where[k], k)
	}
	return b.String()
}

// A submitter that finds the queue turning tasks away while its length shows
// room, because a worker has taken the task in the cell the tail reached and
// not yet handed the cell back, gets its task in once the cell is back, even
// with every worker busy: it waited for the queue to drain to the low-water
// mark instead, which a worker blocked on that submitter never let it reach
// (Windows CI, HTTP/2 connections whose read loop submits stream tasks).
func TestAdaptiveSubmitterWaitsOnlyForTheCellHandedBack(t *testing.T) {
	tp := NewAdaptive(AdaptiveConfig{MaxWorkers: 1, QueueSize: 4})
	b := newBlocker()
	defer tp.Stop()
	defer b.open()
	if !tp.Go(b.task()) {
		t.Fatal("rejected")
	}
	waitFor(t, "the worker to be held", func() bool { return b.running.Load() == 1 })
	p := tp.backend.(*adaptiveBackend).shards[0]
	for p.ring.len() < int(p.ring.limit) {
		if !tp.TryGo(func() {}) {
			t.Fatal("the queue filled early")
		}
	}
	// A worker takes the head task, and is held before it hands the cell back.
	s := p.ring.head.Load()
	head := s.head.Load()
	if !s.head.CompareAndSwap(head, head+1) {
		t.Fatal("head moved")
	}
	cell := &s.cells[head&s.mask]
	cell.task = nil
	submitted := make(chan bool, 1)
	go func() { submitted <- tp.Go(func() {}) }()
	select {
	case <-submitted:
		t.Fatal("submitted while the cell was held")
	case <-time.After(50 * time.Millisecond):
	}
	s.setSeq(cell, head, head+s.mask+1)
	select {
	case ok := <-submitted:
		if !ok {
			t.Fatal("rejected")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("the cell is back but the submitter still waits\n%s", adaptiveState(tp))
	}
}

// TestAdaptiveWaitingSubmitterGoesFirst checks that a submitter waiting for
// room in a full queue gets the next place a task frees, ahead of submitters
// that did not wait: here TryGo callers that put a task into every cell the
// moment it frees, which kept the queue from ever draining to the half that
// waiters were once granted places at, so the waiter never got in.
func TestAdaptiveWaitingSubmitterGoesFirst(t *testing.T) {
	tp := NewAdaptive(AdaptiveConfig{MaxWorkers: 1, QueueSize: 4})
	defer tp.Stop()
	var stop atomic.Bool
	var wg sync.WaitGroup
	defer func() {
		stop.Store(true)
		wg.Wait()
	}()
	work := func() { time.Sleep(50 * time.Microsecond) }
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				if !tp.TryGo(work) {
					runtime.Gosched()
				}
			}
		}()
	}
	p := tp.backend.(*adaptiveBackend).shards[0]
	waitFor(t, "the queue to fill", func() bool { return p.ring.len() >= int(p.ring.limit) })
	// Waiting for the half took from under a second to past five; one waiter
	// after another, the old wait was all but sure to miss the deadline.
	deadline := time.After(10 * time.Second)
	for i := range 5 {
		ran := make(chan struct{})
		go tp.Go(func() { close(ran) })
		select {
		case <-ran:
		case <-deadline:
			t.Fatalf("waiter %d's task never ran while others kept the queue full\n%s", i, adaptiveState(tp))
		}
	}
}
