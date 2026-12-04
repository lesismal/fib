package taskpool

import (
	"testing"
	"time"
)

// The ring's length and room hold their bounds in the states a moving
// consumer or producer can leave them in for an instant: a head read past
// the tail is an empty queue, and a segment whose older ones hold the whole
// limit has no room.
func TestTaskRingBoundsInPassingStates(t *testing.T) {
	r := newTaskRing(4)
	r.head.Load().head.Store(3)
	if n := r.len(); n != 0 {
		t.Fatalf("len with the head past the tail = %d", n)
	}
	r = newTaskRing(4)
	ahead := newRingSegment(4, r.limit, r.limit+2)
	if room, older := r.room(ahead); room != 0 || older != r.limit+2 {
		t.Fatalf("room behind a full limit = %d, older %d", room, older)
	}
}

func TestQueuedOfPoolsWithAndWithoutAQueue(t *testing.T) {
	inline := NewInline("test-inline-queued")
	defer inline.Stop()
	if q, size := inline.Queued(); q != 0 || size != 0 {
		t.Fatalf("an inline pool's queue: %d of %d", q, size)
	}
	elastic := NewWithMode("test-elastic-queued", ModeElastic, 1, 4)
	defer elastic.Stop()
	if q, size := elastic.Queued(); q != 0 || size != 4 {
		t.Fatalf("an elastic pool's queue: %d of %d", q, size)
	}
	if s := elastic.QueueStats(); s.QueueSize != 4 || s.MaxQueued != 0 {
		t.Fatalf("an elastic pool's QueueStats: %+v", s)
	}
}

// A sample of a pool whose queue holds nothing, an elastic pool's of size
// zero, finds nothing to warn about.
func TestSampleOfAQueueOfNoSize(t *testing.T) {
	tp := NewWithMode("test-elastic-unqueued", ModeElastic, 1, 0)
	defer tp.Stop()
	if s := tp.Sample(); s.QueueSize != 0 || s.MaxQueued != 0 {
		t.Fatalf("Sample: %+v", s)
	}
	if q, size, fullest := chanState(make(chan Task)); q != 0 || size != 0 || fullest != 0 {
		t.Fatalf("chanState of an unbuffered channel: %d, %d, %d", q, size, fullest)
	}
}

// With automatic sampling off, a submission to a deep channel queue arms
// nothing.
func TestCheckDeepWithAutoSampleOff(t *testing.T) {
	autoSampling(t, false)
	tp := NewAdaptiveChan(AdaptiveConfig{Name: "test-chan-unsampled", MaxWorkers: 1, QueueSize: 2})
	defer tp.Stop()
	release := holdWorker(t, tp)
	done := make(chan struct{}, 2)
	for range 2 {
		if !tp.Go(func() { done <- struct{}{} }) {
			t.Fatal("a task was turned away")
		}
	}
	if tp.watch.armed.Load() {
		t.Fatal("the watch was armed with automatic sampling off")
	}
	release()
	for range 2 {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("a queued task did not run")
		}
	}
}

// A level the queue rises past again within warnEvery of its last warning
// is counted, and its log line held back.
func TestWarningHeldWithinWarnEvery(t *testing.T) {
	queue := &fakeQueue{size: 100}
	w := newQueueWatch(&executor{name: "test-held-warning"})
	w.queue, w.workers = queue, func() int { return 1 }
	now := time.Now()
	queue.queued, queue.fullest = WarnLevels[0], WarnLevels[0]
	w.observe(now)
	queue.queued, queue.fullest = 0, 0
	w.observe(now.Add(time.Second))
	queue.queued, queue.fullest = WarnLevels[0], WarnLevels[0]
	w.observe(now.Add(2 * time.Second))
	if got := w.warnings[0].Load(); got != 2 {
		t.Fatalf("warnings at the first level: %d", got)
	}
	if w.held[0] != 1 {
		t.Fatalf("held warnings at the first level: %d", w.held[0])
	}
}

// A batch that waits for room in a full queue stops queueing once the pool
// stops, and reports how many it queued.
func TestGoTasksStopsWhenThePoolStops(t *testing.T) {
	tp := NewAdaptive(AdaptiveConfig{Name: "test-batch-stopped", MaxWorkers: 1, QueueSize: 2})
	release := holdWorker(t, tp)
	tasks := make([]Task, 8)
	for i := range tasks {
		tasks[i] = taskFunc(func() {})
	}
	queued := make(chan int, 1)
	go func() { queued <- tp.GoTasks(tasks) }()
	b := tp.backend.(*adaptiveBackend)
	waitFor(t, "the batch to wait for room", func() bool {
		for _, p := range b.shards {
			if p.roomWaiting.Load() > 0 {
				return true
			}
		}
		return false
	})
	stopped := make(chan struct{})
	go func() { tp.Stop(); close(stopped) }()
	select {
	case n := <-queued:
		if n >= len(tasks) {
			t.Fatalf("GoTasks queued %d of %d into a stopped pool", n, len(tasks))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("GoTasks did not return")
	}
	release()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}
}
