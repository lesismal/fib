// Package taskpool provides interchangeable bounded task schedulers.
package taskpool

import (
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/lesismal/fib/log"
)

type Mode uint8

// Every mode grows and shrinks its workers with the load, except ModeInline,
// which has none. The zero Mode is not a mode: it was ModeCond, a fixed set of
// workers, which is gone, and the others keep the values they had.
const (
	// ModeElastic forks a worker per submission while it has capacity, lets
	// idle ones linger briefly, and retires them after that. The worker count
	// is a ceiling rather than a population.
	ModeElastic Mode = iota + 1
	// ModeAdaptive keeps parked workers between tasks, but grows the
	// population when tasks arrive to find every worker busy and retires
	// workers that stay idle, between a floor and a ceiling that Resize can
	// move while the pool runs. See NewAdaptive.
	ModeAdaptive
	// ModeInline runs each task on the goroutine that submits it, under the
	// same panic recovery as the other modes, and has no workers or queue of
	// its own. It suits a submitter that is itself one of many goroutines
	// spreading the load, such as one event loop among several, where handing
	// the task to another goroutine would only add a wake-up. See NewInline.
	ModeInline
	// ModeAdaptiveChan grows and shrinks as ModeAdaptive does, but its
	// workers wait on the queue, a channel, rather than on a mutex-guarded
	// stack, and a submitter waits for room on the channel rather than on a
	// condition variable. Resize moves its floor and ceiling as well. See
	// NewAdaptiveChan.
	ModeAdaptiveChan
)

func (m Mode) String() string {
	switch m {
	case ModeElastic:
		return "elastic"
	case ModeAdaptive:
		return "adaptive"
	case ModeInline:
		return "inline"
	case ModeAdaptiveChan:
		return "adaptive-chan"
	default:
		return fmt.Sprintf("Mode(%d)", m)
	}
}

func (m Mode) Valid() bool {
	return m == ModeElastic || m == ModeAdaptive || m == ModeInline || m == ModeAdaptiveChan
}

// Adaptive reports whether the pool grows and shrinks between a floor and a
// ceiling, which Resize can move: ModeAdaptive and ModeAdaptiveChan.
func (m Mode) Adaptive() bool { return m == ModeAdaptive || m == ModeAdaptiveChan }

type Task interface{ RunTask() }

type taskFunc func()

func (f taskFunc) RunTask() { f() }

type backend interface {
	submit(Task) bool
	submitBatch([]Task) int
	stop()
	workerCount() int
	// attrs describes what the backend runs once built, as key-value
	// pairs.
	attrs() []any
}

// trySubmitter is a backend that can turn a task away when its queue is full
// rather than wait for room; see TaskPool.TryGo.
type trySubmitter interface {
	trySubmit(Task) bool
}

// executor runs a pool's tasks, and knows which pool it runs them for so
// that what it logs says so.
type executor struct {
	name    string
	id      uint64
	mu      sync.RWMutex
	handler func(any, []byte)
	// watch is the pool's, which a submission that finds the queue deep
	// arms; see queueWatch.
	watch *queueWatch
}

func (e *executor) setPanicHandler(handler func(any, []byte)) {
	e.mu.Lock()
	e.handler = handler
	e.mu.Unlock()
}

func (e *executor) call(task Task) {
	defer func() {
		if recovered := recover(); recovered != nil {
			e.mu.RLock()
			handler := e.handler
			e.mu.RUnlock()
			if handler != nil {
				handler(recovered, debug.Stack())
				return
			}
			log.Error("taskpool: task panicked", "pool", e.name, "id", e.id,
				"panic", fmt.Sprint(recovered), "stack", log.Lines(debug.Stack()))
		}
	}()
	task.RunTask()
}

type TaskPool struct {
	executor *executor
	backend  backend
	mode     Mode
	stopped  atomic.Bool
	// watch is what the pool keeps of its queue's depth; see QueueStats.
	watch *queueWatch
}

// New creates a ModeAdaptive pool that grows to maxConcurrent workers under
// load and retires every one of them when idle. name labels the pool in what
// it logs.
func New(name string, maxConcurrent, queueSize int) *TaskPool {
	return NewWithMode(name, ModeAdaptive, maxConcurrent, queueSize)
}

// NewWithMode creates a pool of the given mode, labelled name in what it
// logs. For ModeAdaptive and ModeAdaptiveChan, maxConcurrent is the ceiling
// and the floor is zero; NewAdaptive and NewAdaptiveChan set both. ModeInline ignores both sizes.
func NewWithMode(name string, mode Mode, maxConcurrent, queueSize int) *TaskPool {
	if mode == ModeInline {
		return NewInline(name)
	}
	if maxConcurrent <= 0 {
		panic("taskpool: maxConcurrent must be greater than zero")
	}
	if queueSize < 0 {
		panic("taskpool: queueSize must not be negative")
	}
	switch mode {
	case ModeElastic:
		return start(name, mode, func(executor *executor) backend {
			return newElasticPool(executor, maxConcurrent, queueSize)
		})
	case ModeAdaptive:
		return NewAdaptive(AdaptiveConfig{
			Name: name, MaxWorkers: maxConcurrent, QueueSize: queueSize,
		})
	case ModeAdaptiveChan:
		return NewAdaptiveChan(AdaptiveConfig{
			Name: name, MaxWorkers: maxConcurrent, QueueSize: queueSize,
		})
	default:
		panic("taskpool: invalid mode")
	}
}

// logStatus switches the line a pool logs once it has started.
var logStatus atomic.Bool

// SetLogStatus switches whether the pools created from now on log, under
// their name, what they run once started. It is off by default. A task that
// panics with no panic handler is logged either way.
func SetLogStatus(on bool) { logStatus.Store(on) }

// poolIDs numbers the pools built, so that the lines one pool logs can be
// told from another's even when the two share a name.
var poolIDs atomic.Uint64

// start builds a pool's backend. When SetLogStatus has switched it on, it logs
// under the pool's name what the pool runs once it has started: the shards,
// workers and queue its parameters resolved to.
func start(name string, mode Mode, build func(*executor) backend) *TaskPool {
	executor := &executor{name: name, id: poolIDs.Add(1)}
	executor.watch = newQueueWatch(executor)
	pool := &TaskPool{executor: executor, backend: build(executor), mode: mode, watch: executor.watch}
	pool.watch.setBackend(pool.backend)
	register(pool)
	if logStatus.Load() {
		label := []any{"pool", name, "id", executor.id, "mode", mode.String()}
		log.Info("taskpool: started", append(label, pool.backend.attrs()...)...)
	}
	return pool
}

// Name reports the name the pool was created with.
func (tp *TaskPool) Name() string { return tp.executor.name }

// Mode reports the mode the pool was created with.
func (tp *TaskPool) Mode() Mode { return tp.mode }

// SetPanicHandler sets what a task that panics is reported to, with the
// value it panicked with and its stack. Without one, the pool logs the panic
// under its name; the pool goes on running either way.
func (tp *TaskPool) SetPanicHandler(handler func(any, []byte)) {
	tp.executor.setPanicHandler(handler)
}

// Go runs f on one of the pool's workers. It reports false, and f does not
// run, once the pool has stopped.
//
// When every worker the pool may run is busy and its queue is full, Go waits
// for room. A task of the pool must therefore never submit to its own pool
// with Go, GoTask or GoTasks: were every worker waiting so, none would be left
// to take a task off the queue, and the pool would stop for good. Submitting
// to another pool may wait, as long as no chain of such waits leads back to
// the pool it started from. A caller that may not wait at all uses TryGo.
func (tp *TaskPool) Go(f func()) bool {
	if f == nil {
		return true
	}
	return tp.GoTask(taskFunc(f))
}

// GoTask is Go for a Task, and waits for room as Go does.
func (tp *TaskPool) GoTask(task Task) bool {
	if task == nil {
		return true
	}
	return tp.backend.submit(task)
}

// TryGo is Go for a caller that must not wait for room in the queue, such as
// an event loop: it reports false, and f does not run, when the queue is full
// as well as when the pool has stopped. A ModeAdaptive or ModeAdaptiveChan
// pool turns f away; one of another mode waits for room as Go does.
func (tp *TaskPool) TryGo(f func()) bool {
	if f == nil {
		return true
	}
	if t, ok := tp.backend.(trySubmitter); ok {
		if t.trySubmit(taskFunc(f)) {
			return true
		}
		if !tp.stopped.Load() {
			tp.rejectedFull()
		}
		return false
	}
	return tp.backend.submit(taskFunc(f))
}

// GoTasks submits tasks in order and returns how many were accepted. Tasks
// must be non-nil. A short count means the pool stopped; the suffix
// tasks[n:] was not accepted. It waits for room as Go does.
func (tp *TaskPool) GoTasks(tasks []Task) int {
	if len(tasks) == 0 {
		return 0
	}
	return tp.backend.submitBatch(tasks)
}

// TryGoTasks is GoTasks for a caller that must not wait for room: it
// submits tasks in order until the queue is full or the pool has stopped, and
// returns how many it accepted. Only ModeAdaptive and ModeAdaptiveChan pools
// turn tasks away; one of another mode accepts none, so that its caller never
// waits.
func (tp *TaskPool) TryGoTasks(tasks []Task) int {
	t, ok := tp.backend.(trySubmitter)
	if !ok {
		return 0
	}
	for i, task := range tasks {
		if !t.trySubmit(task) {
			return i
		}
	}
	return len(tasks)
}

// Call runs f here, on the calling goroutine, under the panic recovery the
// pool gives its tasks.
func (tp *TaskPool) Call(f func()) { tp.executor.call(taskFunc(f)) }

// Stop stops the pool: it takes no more tasks, and its workers leave once
// the tasks already queued have run.
func (tp *TaskPool) Stop() {
	tp.stopped.Store(true)
	tp.watch.stopped.Store(true)
	tp.backend.stop()
}

// Stopped reports whether Stop has been called, which tells a TryGo that
// failed because the pool stopped from one that found its queue full.
func (tp *TaskPool) Stopped() bool { return tp.stopped.Load() }

// Workers reports how many workers the pool is running: the forked workers
// under ModeElastic, the current population under ModeAdaptive and ModeAdaptiveChan, and none under ModeInline.
func (tp *TaskPool) Workers() int { return tp.backend.workerCount() }

// Resize moves a ModeAdaptive or ModeAdaptiveChan pool's floor and ceiling while it runs. Raising
// the floor starts workers at once, and lowering the ceiling retires the
// workers over it: idle ones at once, busy ones as they finish their task.
// It reports false, and changes nothing, for a pool of any other mode. It
// panics if maxWorkers is not positive or minWorkers is not between zero and
// maxWorkers.
func (tp *TaskPool) Resize(minWorkers, maxWorkers int) bool {
	resizer, ok := tp.backend.(interface {
		resize(minWorkers, maxWorkers int)
	})
	if !ok {
		return false
	}
	validateAdaptiveRange(minWorkers, maxWorkers)
	resizer.resize(minWorkers, maxWorkers)
	return true
}
