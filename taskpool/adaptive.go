package taskpool

import (
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	_ "unsafe" // for go:linkname
)

// defaultShrinkInterval is how often an adaptive pool looks for workers it
// did not need. It is long next to the elastic pool's idle linger on purpose:
// a resident worker is kept for its warm stack, and giving one up only to fork
// its replacement a moment later is the churn this pool exists to avoid.
const defaultShrinkInterval = time.Second

// AdaptiveConfig sizes a ModeAdaptive pool.
type AdaptiveConfig struct {
	// Name labels the pool in what it logs.
	Name string
	// MinWorkers is the resident floor: the pool starts this many workers and
	// never retires below it. Zero lets the pool retire every worker while it
	// is idle, and start them again when work arrives.
	MinWorkers int
	// MaxWorkers is the ceiling the pool grows to under load. It must be
	// greater than zero and not below MinWorkers.
	MaxWorkers int
	// QueueSize bounds the tasks waiting for a worker. A submission that finds
	// the queue full waits for room. The queue starts small and grows with
	// its deepest backlog, up to this.
	QueueSize int
	// ShrinkInterval is how often the pool retires workers that stayed idle
	// for the whole of the previous interval. Zero means one second.
	ShrinkInterval time.Duration
	// Sharding picks how a task is assigned to a shard: by the task's own key
	// when it is a ShardKeyer (the default), or by the submitter's P. See
	// Sharding.
	Sharding Sharding
}

// NewAdaptive creates a ModeAdaptive pool.
//
// Its workers park between tasks, but their number follows
// the load. Tasks that find every worker busy and none on its way to the
// queue start a new one, up to MaxWorkers, so a burst of tasks that block is
// absorbed by more workers rather than a longer queue, while short tasks are
// left to the workers already running them. Once per ShrinkInterval the pool
// looks at the fewest workers that sat idle at any moment of the interval:
// those were never needed, and half of them are retired, never taking the pool
// below MinWorkers. Halving rather than retiring them all lets a pool that
// grew for a burst step back down over a few intervals instead of dropping
// the workers the next burst would want. See adaptivePool for how workers are
// woken.
func NewAdaptive(config AdaptiveConfig) *TaskPool {
	validateAdaptiveRange(config.MinWorkers, config.MaxWorkers)
	if config.QueueSize < 0 {
		panic("taskpool: queueSize must not be negative")
	}
	return start(config.Name, ModeAdaptive, func(executor *executor) backend {
		return newAdaptiveBackend(executor, config)
	})
}

func validateAdaptiveRange(minWorkers, maxWorkers int) {
	if maxWorkers <= 0 {
		panic("taskpool: maxWorkers must be greater than zero")
	}
	if minWorkers < 0 || minWorkers > maxWorkers {
		panic("taskpool: minWorkers must be between zero and maxWorkers")
	}
}

// adaptiveBackend spreads an adaptive pool over shards, since one queue and
// lock shared by every producer and worker would be the limit on many cores,
// and runs the one goroutine that shrinks all of them.
//
// The shards share one ceiling rather than splitting it, and a shard that
// needs a worker the ceiling will not start takes a parked one from another
// shard, so that tasks do not wait on one shard while workers sit idle on
// the rest. A submission goes to the lighter of two shards; see pick.
type adaptiveBackend struct {
	shards      []*adaptivePool
	sharding    Sharding
	budget      workerBudget
	interval    time.Duration
	workerWG    sync.WaitGroup
	stopJanitor chan struct{}
	janitorDone chan struct{}
	stopOnce    sync.Once
}

func newAdaptiveBackend(executor *executor, config AdaptiveConfig) *adaptiveBackend {
	interval := config.ShrinkInterval
	if interval <= 0 {
		interval = defaultShrinkInterval
	}
	queueSize := config.QueueSize
	shards := shardCount(config.MaxWorkers)
	if queueSize < shards {
		// Every shard needs a slot to queue into.
		queueSize = shards
	}
	b := &adaptiveBackend{interval: interval, sharding: config.Sharding, stopJanitor: make(chan struct{}), janitorDone: make(chan struct{})}
	b.budget.shards = int32(shards)
	for i := 0; i < shards; i++ {
		p := newAdaptivePool(b, executor, share(queueSize, shards, i), int32(i))
		b.shards = append(b.shards, p)
	}
	b.resize(config.MinWorkers, config.MaxWorkers)
	go b.janitor(interval)
	return b
}

// share is shard i's part of total, with the remainder spread over the
// leading shards so the parts add up to total.
func share(total, shards, i int) int {
	part := total / shards
	if i < total%shards {
		part++
	}
	return part
}

// pick chooses the shard a submission goes to: the one of the P the
// submitter runs on, so that a submitter keeps feeding the shard whose
// workers are already running its tasks and take the next without being
// woken, and submitters on different Ps do not contend for one shard or one
// counter. A shard that has tasks queued and no parked worker to take them
// is weighed against another, chosen at random, and the one with the less
// work waiting on it is taken, so that a shard its tasks have tied up, or
// whose queue is full, is not handed more while others are idle.
func (b *adaptiveBackend) pick() *adaptivePool {
	n := len(b.shards)
	i := procPin() % n
	procUnpin()
	p := b.shards[i]
	if n == 1 || p.idleCount.Load() > 0 || p.ring.len() == 0 {
		return p
	}
	if q := b.shards[(i+1+rand.IntN(n-1))%n]; q.backlog() < p.backlog() {
		return q
	}
	return p
}

// spill queues task on a shard other than full, whose queue turned it away,
// and reports whether one took it. It starts at a random shard, so that the
// submitters a full shard turns away do not all fill the same next one, and
// passes over the shards whose queues are full too. A shard that takes it is
// counted in and kicked as a submission of its own would be. It is the slow
// path of a submission whose shard is full: a submission waits for room, or
// TryGo turns its task away, only once every shard's queue is full.
func (b *adaptiveBackend) spill(full *adaptivePool, task Task) bool {
	n := len(b.shards)
	if n == 1 {
		return false
	}
	from := rand.IntN(n)
	for i := 0; i < n; i++ {
		q := b.shards[(from+i)%n]
		if q == full || q.ring.len() >= int(q.ring.limit) {
			continue
		}
		if q.trySubmit(task) {
			return true
		}
	}
	return false
}

func (b *adaptiveBackend) submit(task Task) bool { return b.pickTask(task).submit(task) }

func (b *adaptiveBackend) trySubmit(task Task) bool {
	p := b.pickTask(task)
	return p.trySubmit(task) || b.spill(p, task)
}

func (b *adaptiveBackend) submitBatch(tasks []Task) int {
	if b.sharding == ShardByTask {
		return b.submitBatchByTask(tasks)
	}
	return b.pick().submitBatch(tasks)
}

// submitBatchByTask queues each task of the batch on the shard its key picks,
// counting the shards it touches in once and sending workers to each of them
// once at the end, so that a batch of one submitter's tasks spread over many
// shards does not wake a worker for each. A task that is not a ShardKeyer goes
// where pick sends it. It returns how many tasks were accepted; a shorter
// count means the pool stopped mid-batch.
func (b *adaptiveBackend) submitBatchByTask(tasks []Task) int {
	n := len(b.shards)
	if n > shardBitLimit {
		return b.submitEachByTask(tasks)
	}
	var touched, deep, queued uint64
	submitted := 0
	for _, task := range tasks {
		p := b.pickTask(task)
		bit := uint64(1) << uint(p.index)
		if touched&bit == 0 {
			p.submitting.Add(1)
			touched |= bit
		}
		if p.stopped.Load() {
			break
		}
		r := p.ring.put(task)
		if r == pushFull {
			if !p.pushSlow(task) {
				break
			}
			r = pushed
		}
		if r == pushedDeep {
			deep |= bit
		}
		queued |= bit
		submitted++
	}
	for i := range n {
		bit := uint64(1) << uint(i)
		if touched&bit == 0 {
			continue
		}
		p := b.shards[i]
		p.submitting.Add(-1)
		if deep&bit != 0 {
			p.deep()
		}
		if queued&bit != 0 {
			p.kick()
		}
	}
	return submitted
}

// shardBitLimit is the number of shards submitBatchByTask groups with bit
// sets, enough for the machines Go programs run on.
const shardBitLimit = 64

// submitEachByTask is submitBatch for a pool of more shards than
// submitBatchByTask counts in a word: the same order and stopping, one
// submission per task.
func (b *adaptiveBackend) submitEachByTask(tasks []Task) int {
	submitted := 0
	for _, task := range tasks {
		if !b.submit(task) {
			break
		}
		submitted++
	}
	return submitted
}

func (b *adaptiveBackend) stop() {
	b.stopOnce.Do(func() {
		close(b.stopJanitor)
		<-b.janitorDone
		for _, p := range b.shards {
			p.stop()
		}
		b.workerWG.Wait()
	})
}

func (b *adaptiveBackend) workerCount() int {
	total := 0
	for _, p := range b.shards {
		total += p.workerCount()
	}
	return total
}

func (b *adaptiveBackend) queueLen() (queued, size int) {
	for _, p := range b.shards {
		queued += p.ring.len()
		size += int(p.ring.limit)
	}
	return queued, size
}

func (b *adaptiveBackend) queueState() (queued, size, fullest int) {
	for _, p := range b.shards {
		q, limit := p.ring.len(), int(p.ring.limit)
		queued += q
		size += limit
		fullest = max(fullest, q*100/limit)
	}
	return queued, size, fullest
}

func (b *adaptiveBackend) grownPast() (grown int) {
	for _, p := range b.shards {
		grown = max(grown, p.ring.grownPast())
	}
	return grown
}

func (b *adaptiveBackend) attrs() []any {
	minWorkers, queueSize := 0, 0
	for _, p := range b.shards {
		p.mu.Lock()
		minWorkers += p.minWorkers
		p.mu.Unlock()
		queueSize += int(p.ring.limit)
	}
	return []any{
		"shards", len(b.shards), "sharding", b.sharding.String(), "workers", b.workerCount(), "minWorkers", minWorkers,
		"maxWorkers", int(b.budget.ceiling.Load()), "queueSize", queueSize, "shrinkInterval", b.interval,
	}
}

// resize splits a new floor over the shards and moves the ceiling they
// share. The shard count was fixed when the pool was built, so a ceiling
// below it still leaves every shard one worker, which a shard needs to run
// what lands on it.
func (b *adaptiveBackend) resize(minWorkers, maxWorkers int) {
	b.budget.ceiling.Store(int32(maxWorkers))
	for i, p := range b.shards {
		p.resize(share(minWorkers, len(b.shards), i))
	}
}

// adopt moves a parked worker from another shard to p, for p to run what the
// ceiling will not start a worker for. It takes one from any shard with more
// than its first worker. The floor is the pool's, not a shard's, so a worker
// taken from a shard at its part of the floor takes that part along, and p
// keeps it resident instead. The worker comes back counted out of its shard
// and into p; the caller sends it to p. It reports nil when no shard has one
// to spare.
func (b *adaptiveBackend) adopt(p *adaptivePool) *adaptiveWorker {
	n := len(b.shards)
	from := rand.IntN(n)
	for i := 0; i < n; i++ {
		q := b.shards[(from+i)%n]
		if q == p || q.idleCount.Load() == 0 {
			continue
		}
		q.mu.Lock()
		var w *adaptiveWorker
		floor := false
		if !q.stopped.Load() && q.workers.Load() > 1 {
			w = q.popIdleLocked()
		}
		if w != nil {
			if floor = int(q.workers.Load()) <= q.minWorkers; floor {
				q.minWorkers--
			}
			q.count(-1)
		}
		q.mu.Unlock()
		if w == nil {
			continue
		}
		if floor {
			p.mu.Lock()
			p.minWorkers++
			p.mu.Unlock()
		}
		// It takes the budget q just gave back, or is p's first worker.
		p.count(1)
		return w
	}
	return nil
}

// rescue sends a worker to each shard other than except that has tasks
// queued and none on the way to them. Such a shard asked for a worker while
// the budget was spent and got none, and its tasks wait for one of its own
// busy workers to finish, which for tasks that block may be never. So
// whoever gives budget back, a worker retiring over the ceiling or a shrink,
// passes it on to the shards that ran short of it.
func (b *adaptiveBackend) rescue(except *adaptivePool) {
	for _, p := range b.shards {
		if p != except && p.ring.len() > 0 && p.waking.Load() == 0 {
			p.kick()
		}
	}
}

// workerBudget is the ceiling an adaptive pool's shards share. A shard with
// no worker may always start one, so that a task that lands on it always has
// a worker to run it; a shard's further workers draw on the budget, which is
// the ceiling less a first worker for every shard, whether or not it has one
// yet. Were it the ceiling less the first workers there are, a shard could
// take the whole of it while the others had none, and their first workers
// would take the pool over its ceiling for as long as its tasks ran, which
// for tasks that block may be until they are released: MaxWorkers 16 ran 17.
// Only a ceiling lowered below the shard count leaves the pool over it, since
// every shard keeps its first worker; see resize.
type workerBudget struct {
	_ cacheLinePad
	// extra counts the workers past each shard's first, and firsts the
	// shards that have a worker.
	extra   atomic.Int32
	firsts  atomic.Int32
	ceiling atomic.Int32
	// shards is the shard count, fixed when the pool is built.
	shards int32
	_      cacheLinePad
}

// further is how many workers past their first the ceiling leaves the shards.
func (b *workerBudget) further() int32 { return max(0, b.ceiling.Load()-b.shards) }

// take draws one worker past a shard's first on the budget, reporting false
// when it is spent.
func (b *workerBudget) take() bool {
	for {
		extra := b.extra.Load()
		if extra >= b.further() {
			return false
		}
		if b.extra.CompareAndSwap(extra, extra+1) {
			return true
		}
	}
}

// room reports whether take would draw a worker now.
func (b *workerBudget) room() bool {
	return b.extra.Load() < b.further()
}

// excess is how many workers past their first the shards run over what the
// budget leaves them, which a resize that lowered the ceiling leaves them
// doing.
func (b *workerBudget) excess() int32 {
	return b.extra.Load() - b.further()
}

func (b *adaptiveBackend) janitor(interval time.Duration) {
	defer close(b.janitorDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			for _, p := range b.shards {
				p.shrink()
			}
			// Shrinking gave budget back, and a shard may have been left
			// waiting for it; see rescue.
			b.rescue(nil)
		case <-b.stopJanitor:
			return
		}
	}
}

// maxWaking bounds the workers a shard has woken or started that have not yet
// reached its queue. See adaptivePool. One fans out a hop at a time, which is
// slow to spread a burst of blocking tasks; more than two wakes workers that
// arrive to find the queue drained.
const maxWaking = 2

// adaptiveWorker is a parked worker's own wake-up. A worker is taken off the
// idle stack by whoever wakes it, so it is never woken twice and a send never
// blocks: a shard sends it the index of the shard whose queue it goes to,
// which is another shard's when adopt moved it, and retireWorker retires it.
//
// Nothing a parked worker's frames hold may be a stack object: a variable
// whose address is taken and that holds a pointer. The collector indexes the
// stack objects of every goroutine it scans with work buffers from one global
// list, and a server keeps thousands of workers parked, so with them it took
// those buffers for each of them on every cycle: on 64 CPUs, HttpArena's
// pipelined HTTP/1 profile spent 6% of the server's CPU contending for that
// list with them, and 2.7% once they held none, serving 6% more requests.
// Hence a shard's index on the channel rather than the shard itself,
// whose address the receive would take, wakeups kept here rather than on the
// worker's stack, and no defer in the worker's frame.
type adaptiveWorker struct {
	wake    chan int32
	wakeups wakeups
}

// retireWorker is what a parked worker is sent to leave.
const retireWorker = -1

func newAdaptiveWorker() *adaptiveWorker {
	return &adaptiveWorker{wake: make(chan int32, 1)}
}

// adaptivePool is one shard: a bounded queue, and workers that park on a
// stack of their own wake-ups between tasks.
//
// A worker is woken for the queue rather than for a task, and whichever
// worker reaches the queue takes the tasks there until it is empty. Waking
// one worker per task, as signalling a condition variable per task does,
// makes a batch of n tasks cost n wake-ups although a woken worker usually
// finds the batch half drained by the ones before it; every wake-up readies a
// goroutine and often a whole thread, and on a busy server that churn was
// most of the pool's CPU time.
// So a shard keeps at most maxWaking workers on their way to the queue, and
// each worker that takes a task and still sees more waiting than are coming
// for them wakes the next one. The pool fans out one worker per hop for as
// long as tasks are left behind, which is how fast it fans out for tasks that
// block, and stops as soon as the workers already running keep up, which is
// what short tasks need.
//
// Only a task that finds every worker busy and none coming grows the pool. A
// worker woken but not yet running counts as coming, so a burst grows the
// pool by the workers it keeps busy rather than by one per task.
//
// The stack is last in, first out: the worker woken is the one that parked
// last, whose stack and cache are warm, and the ones at the bottom are those
// the load has not needed for longest, which are the ones shrink retires.
//
// Submitters queue tasks and workers take them without the lock; the lock
// covers the idle stack and waiting for room. A busy shard's submitters and
// workers thus never queue behind each other, nor behind a worker parking: a
// mutex that a parking worker has waited on for long hands itself over in
// turn to every waiter, and a submitter taking it per task then parked and
// was woken per task. What the lock no
// longer orders, two checks cover, each made after the change it races with
// so that the sequentially consistent atomics let one side or the other see
// both: a worker that parks looks at the queue again once it is on the idle
// stack, and a waker that gives up its reservation looks at the idle stack
// again once it has.
type adaptivePool struct {
	backend  *adaptiveBackend
	budget   *workerBudget
	executor *executor
	// index is the shard's place in backend.shards, which is what its
	// workers are sent; see adaptiveWorker.
	index int32
	// workerWG is the backend's, since a worker may move between shards.
	workerWG *sync.WaitGroup
	ring     taskRing
	_        cacheLinePad
	// The counters a wake-up reads and writes share a line, so that a hop
	// of the fan-out moves one line between cores rather than one per
	// counter.
	//
	// waking counts the workers woken or started that have not reached the
	// queue yet. Until they do they are neither idle nor busy: they will take
	// the next tasks queued without being told.
	waking atomic.Int32
	// workers counts the live workers, including those just started and not
	// yet running, and excluding those told to retire. Those past the first
	// are on the budget; see addWorker.
	workers   atomic.Int32
	idleCount atomic.Int32
	// roomWaiting counts the submitters in waiters, which a worker that took
	// a task looks at to know it has one to let in. See waitForRoom.
	roomWaiting atomic.Int32
	_           cacheLinePad
	// What every submission reads and writes has a line of its own, so that
	// submitting does not move the line the wake-ups use.
	//
	// stopped is set under the lock, and read without it too.
	stopped atomic.Bool
	// submitting counts the submissions in flight, which stop waits out
	// before it sets draining.
	submitting atomic.Int32
	// draining tells the workers to leave once they find the queue empty.
	// It is set under the lock, after stopped and once no submission can
	// queue another task.
	draining atomic.Bool
	_        cacheLinePad

	// waitMu guards waiters, the submitters waiting for room in a full
	// queue, the longest waiting first. It is taken only on that slow path,
	// by them and by the workers that let them in.
	waitMu  sync.Mutex
	waiters []*roomWaiter

	mu sync.Mutex
	// idle holds the parked workers, the one parked last on top. idleCount
	// mirrors its length for the checks made without the lock.
	idle       []*adaptiveWorker
	minWorkers int
	// lowIdle is the fewest workers parked at any moment since the last
	// shrink: the ones at the bottom of the stack that no task reached.
	lowIdle int
}

func newAdaptivePool(b *adaptiveBackend, executor *executor, queueSize int, index int32) *adaptivePool {
	p := &adaptivePool{backend: b, budget: &b.budget, executor: executor, workerWG: &b.workerWG, index: index}
	p.ring.init(queueSize, ringStartCells)
	return p
}

// backlog is how much work waits on the shard for a worker: the tasks queued,
// less the parked workers that would take them at once.
func (p *adaptivePool) backlog() int { return p.ring.len() - int(p.idleCount.Load()) }

// addWorker counts a new worker in, drawing on the budget unless it is the
// shard's first. It reports false, counting nothing, when the budget is spent.
//
// What it draws it keeps across a lost race for the count, which another
// worker joining or leaving the shard causes, rather than handing it back
// and taking it again: the budget is shared, and a shard that looked at it in
// between would find it spent although it was not, and leave its queued
// tasks with no worker coming for them.
func (p *adaptivePool) addWorker() bool {
	taken := false
	for {
		workers := p.workers.Load()
		if workers == 0 {
			if taken {
				// The shard lost its last worker meanwhile, so this one is
				// its first and not on the budget.
				p.budget.extra.Add(-1)
				taken = false
			}
			if p.workers.CompareAndSwap(0, 1) {
				p.budget.firsts.Add(1)
				return true
			}
			continue
		}
		if !taken {
			if !p.budget.take() {
				return false
			}
			taken = true
		}
		if p.workers.CompareAndSwap(workers, workers+1) {
			return true
		}
	}
}

// count moves the shard's worker count by delta, keeping the budget's counts
// of first and further workers in step with it.
func (p *adaptivePool) count(delta int32) {
	after := p.workers.Add(delta)
	before := after - delta
	p.budget.extra.Add(max(0, after-1) - max(0, before-1))
	if (before > 0) != (after > 0) {
		if after > 0 {
			p.budget.firsts.Add(1)
		} else {
			p.budget.firsts.Add(-1)
		}
	}
}

// wakeups is the workers a caller has reserved and sets going once it has
// released the lock, so that the wake-ups and forks do not extend the hold
// time the submitters queue behind.
type wakeups struct {
	workers [maxWaking]*adaptiveWorker
	woken   int
	spawn   int
	// adopt records that the ceiling kept a worker from starting, so that
	// kick, which may take the other shards' locks, looks for one to adopt.
	adopt bool
}

func (w *wakeups) run(p *adaptivePool) {
	for i := 0; i < w.woken; i++ {
		w.workers[i].wake <- p.index
		w.workers[i] = nil
	}
	for ; w.spawn > 0; w.spawn-- {
		go p.worker(newAdaptiveWorker())
	}
	w.woken = 0
	if w.adopt {
		w.adopt = false
		p.kick()
	}
}

// reserveWaking claims a place among the workers on their way to the queue
// if the queue holds more tasks than are coming for them and fewer than
// maxWaking are.
func (p *adaptivePool) reserveWaking() bool {
	for {
		waking := p.waking.Load()
		if waking >= maxWaking || int(waking) >= p.ring.len() {
			return false
		}
		if p.waking.CompareAndSwap(waking, waking+1) {
			return true
		}
	}
}

// spawnReserve reserves a new worker if the ceiling allows one. The WaitGroup
// is raised with it, while the caller either holds the lock or is itself a
// counted worker, so that stop cannot find the count at zero before it.
func (p *adaptivePool) spawnReserve() bool {
	if !p.addWorker() {
		return false
	}
	p.workerWG.Add(1)
	return true
}

func (p *adaptivePool) popIdleLocked() *adaptiveWorker {
	n := len(p.idle)
	if n == 0 {
		return nil
	}
	worker := p.idle[n-1]
	p.idle[n-1] = nil
	p.idle = p.idle[:n-1]
	p.idleCount.Add(-1)
	p.lowIdle = min(p.lowIdle, n-1)
	return worker
}

// kickLocked sends workers to the queue until as many are on their way as it
// holds tasks, or maxWaking are. It takes a parked worker if there is one
// and otherwise starts one while the ceiling allows. The workers are only
// reserved here; the caller runs w after unlocking. Holding the lock, it
// needs no second look at the idle stack when it gives a reservation up: a
// worker can only park after it, and looks at the queue again when it does.
func (p *adaptivePool) kickLocked(w *wakeups) {
	for w.woken+w.spawn < maxWaking && p.reserveWaking() {
		if worker := p.popIdleLocked(); worker != nil {
			w.workers[w.woken] = worker
			w.woken++
		} else if p.spawnReserve() {
			w.spawn++
		} else {
			p.waking.Add(-1)
			w.adopt = true
			return
		}
	}
}

// kick is kickLocked for a submitter or a worker, which does not hold the
// lock and takes it only when there is a parked worker to wake.
func (p *adaptivePool) kick() {
	for p.reserveWaking() {
		if p.idleCount.Load() > 0 {
			p.mu.Lock()
			worker := p.popIdleLocked()
			p.mu.Unlock()
			if worker != nil {
				worker.wake <- p.index
				continue
			}
		}
		if p.spawnReserve() {
			go p.worker(newAdaptiveWorker())
			continue
		}
		if worker := p.backend.adopt(p); worker != nil {
			worker.wake <- p.index
			continue
		}
		p.waking.Add(-1)
		// A worker that parked since the idle stack was looked at may have
		// seen this reservation and left the queue to it, and budget given
		// back since it was looked at may have been left to it too: rescue
		// passes budget on only to a shard with nothing on the way, which
		// this reservation made this one look not to be.
		if p.idleCount.Load() == 0 && !p.budget.room() {
			return
		}
	}
}

// roomWaiter is a submitter waiting for room in a full queue, with the task
// it waits to queue.
type roomWaiter struct {
	task Task
	// state is waiterWaiting until a worker lets the task in, the waiter
	// withdraws, or the pool stops; it is set under waitMu.
	state int32
	// done is told once a worker or stop has settled state.
	done chan struct{}
}

const (
	waiterWaiting int32 = iota
	waiterAdmitted
	waiterWithdrawn
	waiterRefused
)

// waitForRoom queues task for a submitter that found the queue full: it
// joins the submitters waiting for room, and the next worker to take a task
// off the queue lets the longest waiting one's task in, into the cell it
// freed, before any submitter that did not wait can take that cell. A cell
// that one took meanwhile does not keep the waiter out: the worker then runs
// its task itself, after the one it took. So each task taken off a full queue
// lets one waiter in, in the order they came.
//
// Waiters once tried the queue again only when it had drained to half its
// limit; submitters that never waited, such as TryGo callers, filled every
// cell that freed meanwhile, and a waiter could wait for seconds, or for
// good, while the queue stayed full of their tasks.
//
// It reports pushed if a worker let the task in, and pushFull, with whether
// the pool still runs, if it did not: the pool stopped, or the queue had
// room by the time the waiter joined, and the caller tries again. A waiter
// counts itself in roomWaiting once it has joined and then looks at the
// queue, and a worker takes a task and then looks at the count, so the
// sequentially consistent atomics let one of them see the other: either the
// worker finds the waiter, or the waiter sees the room.
//
// The queue may show room while it still turns a task away: a worker that
// took the task in the cell the tail reached has yet to hand the cell back.
// The waiter then yields before it tries again; without the yield many such
// waiters spun and kept that worker, preempted or just woken, waiting behind
// them for the CPU: a pool of 8 workers took over 30 seconds for 40,000
// tasks (CI 47335828529).
func (p *adaptivePool) waitForRoom(task Task) (r pushResult, running bool) {
	p.kick()
	w := &roomWaiter{task: task, done: make(chan struct{}, 1)}
	// It joins the list and the count together: counted apart, a worker
	// could let it in, and take it off the count, before it counted itself,
	// and a worker that took a task meanwhile read one waiter fewer than
	// there were, freed a cell no waiter got, and could drain the queue with
	// a waiter left in it (CI 47489098349).
	p.waitMu.Lock()
	p.waiters = append(p.waiters, w)
	p.roomWaiting.Add(1)
	p.waitMu.Unlock()
	if p.stopped.Load() || p.ring.len() < int(p.ring.limit) {
		if p.withdraw(w) {
			if !p.stopped.Load() {
				runtime.Gosched()
			}
			return pushFull, !p.stopped.Load()
		}
		// A worker let it in, or stop refused it, first.
	}
	<-w.done
	if w.state == waiterAdmitted {
		return pushed, true
	}
	return pushFull, false
}

// withdraw takes a waiter that is still waiting out of waiters, and reports
// whether it did.
func (p *adaptivePool) withdraw(w *roomWaiter) bool {
	p.waitMu.Lock()
	defer p.waitMu.Unlock()
	if w.state != waiterWaiting {
		return false
	}
	// It joined last, or close to it.
	for i := len(p.waiters) - 1; i >= 0; i-- {
		if p.waiters[i] == w {
			copy(p.waiters[i:], p.waiters[i+1:])
			p.waiters[len(p.waiters)-1] = nil
			p.waiters = p.waiters[:len(p.waiters)-1]
			break
		}
	}
	w.state = waiterWithdrawn
	p.roomWaiting.Add(-1)
	return true
}

// admitWaiter lets the longest waiting submitter's task in, for a worker
// that has just taken a task off the queue and so freed a cell, or found the
// queue empty. It returns the task when a submitter that did not wait took
// that cell first, for the worker to run itself, and reports whether there
// was a waiter to let in.
func (p *adaptivePool) admitWaiter() (Task, bool) {
	p.waitMu.Lock()
	if len(p.waiters) == 0 {
		p.waitMu.Unlock()
		return nil, false
	}
	w := p.waiters[0]
	p.waiters[0] = nil
	p.waiters = p.waiters[1:]
	if len(p.waiters) == 0 {
		p.waiters = nil
	}
	w.state = waiterAdmitted
	p.roomWaiting.Add(-1)
	p.waitMu.Unlock()
	task := w.task
	w.task = nil
	r := p.ring.put(task)
	w.done <- struct{}{}
	switch r {
	case pushFull:
		return task, true
	case pushedDeep:
		p.deep()
	}
	return nil, true
}

// refuseWaiters tells every submitter waiting for room that the pool has
// stopped. One that joins after this sees stopped, since it looks after it
// joins and stop looks at the waiters after it sets stopped.
func (p *adaptivePool) refuseWaiters() {
	p.waitMu.Lock()
	waiters := p.waiters
	p.waiters = nil
	for _, w := range waiters {
		w.state = waiterRefused
		p.roomWaiting.Add(-1)
	}
	p.waitMu.Unlock()
	for _, w := range waiters {
		w.done <- struct{}{}
	}
}

// deep arms the pool's watch for a push that found the shard's queue deep,
// while automatic sampling is on (see SetAutoSample); see queueWatch. It
// is kept out of line, off the submit path's common case, and reads the
// queue's depth again only for the push that arms the watch.
//
//go:noinline
func (p *adaptivePool) deep() {
	if w := p.executor.watch; autoSample.Load() && !w.armed.Load() {
		w.arm(p.ring.len())
	}
}

// submit queues task without the lock, which it takes only to wait for room
// when the queue is full, and sends a worker to the queue for it the way a
// worker that took a task sends the next one; see kick.
func (p *adaptivePool) submit(task Task) bool {
	p.submitting.Add(1)
	defer p.submitting.Add(-1)
	if p.stopped.Load() {
		return false
	}
	switch p.ring.put(task) {
	case pushFull:
		if !p.pushSlow(task) {
			return false
		}
	case pushedDeep:
		p.deep()
	}
	p.kick()
	return true
}

// trySubmit is submit for a caller that does not wait: it reports false when
// the queue is full.
func (p *adaptivePool) trySubmit(task Task) bool {
	p.submitting.Add(1)
	defer p.submitting.Add(-1)
	if p.stopped.Load() {
		return false
	}
	switch p.ring.put(task) {
	case pushFull:
		return false
	case pushedDeep:
		p.deep()
	}
	p.kick()
	return true
}

// pushSlow queues task once the queue was found full, on another shard if
// one has room, or else waiting for room while every shard stays full, and
// reports false if the pool stopped first.
func (p *adaptivePool) pushSlow(task Task) bool {
	for {
		if p.stopped.Load() {
			return false
		}
		r := p.ring.put(task)
		if r == pushFull {
			if p.backend.spill(p, task) {
				return true
			}
			var running bool
			if r, running = p.waitForRoom(task); r == pushFull && !running {
				return false
			}
		}
		if r != pushFull {
			if r == pushedDeep {
				p.deep()
			}
			return true
		}
	}
}

// submitBatch queues tasks and then sends workers to the queue for them,
// which fan out from there. It returns how many tasks were accepted; a
// shorter count means the pool stopped mid-batch.
func (p *adaptivePool) submitBatch(tasks []Task) int {
	p.submitting.Add(1)
	defer p.submitting.Add(-1)
	submitted := 0
	deep := false
	for _, task := range tasks {
		if p.stopped.Load() {
			break
		}
		r := p.ring.put(task)
		if r == pushFull && !p.pushSlow(task) {
			break
		}
		deep = deep || r == pushedDeep
		submitted++
	}
	if deep {
		p.deep()
	}
	if submitted > 0 {
		p.kick()
	}
	return submitted
}

// retireOverCeiling counts the calling worker out if the shards run more
// workers past their first than the budget leaves them, which a resize that
// lowered the ceiling leaves them doing, and reports whether it did. A
// shard's first worker is not on the budget, so it stays.
func (p *adaptivePool) retireOverCeiling() bool {
	for p.budget.excess() > 0 {
		workers := p.workers.Load()
		if workers <= 1 {
			return false
		}
		if p.workers.CompareAndSwap(workers, workers-1) {
			p.budget.extra.Add(-1)
			return true
		}
	}
	return false
}

// worker runs a worker until it leaves, and then counts it out of the
// backend's WaitGroup. A task's panic does not reach it, since the executor
// isolates each task's, so no defer is needed for that; see adaptiveWorker
// for why there is none.
func (p *adaptivePool) worker(self *adaptiveWorker) {
	wg := p.workerWG
	p.work(self)
	wg.Done()
}

func (p *adaptivePool) work(self *adaptiveWorker) {
	for {
		// This worker was on its way to the queue and has reached it.
		p.waking.Add(-1)
		for {
			if p.retireOverCeiling() {
				// Leave even with work queued, passing it on to a worker
				// that stays, and the budget on to a shard that ran short.
				p.kick()
				p.backend.rescue(p)
				return
			}
			task, ok := p.ring.pop()
			if !ok {
				// No worker parks with a submitter waiting for room: one
				// that joined while the queue drained is let in here.
				if p.roomWaiting.Load() == 0 {
					break
				}
				admitted, any := p.admitWaiter()
				if !any {
					break
				}
				if admitted != nil {
					p.executor.call(admitted)
				}
				continue
			}
			p.kick()
			var admitted Task
			if p.roomWaiting.Load() > 0 {
				admitted, _ = p.admitWaiter()
			}
			p.executor.call(task)
			if admitted != nil {
				p.executor.call(admitted)
			}
		}
		p.mu.Lock()
		if p.draining.Load() {
			if p.ring.len() > 0 {
				// A task queued since the queue was found empty may have
				// been left to this worker by a submitter that saw it
				// running.
				p.mu.Unlock()
				p.waking.Add(1)
				continue
			}
			p.count(-1)
			p.mu.Unlock()
			return
		}
		if p.retireOverCeiling() {
			// A resize that ran while this worker was busy could not retire
			// it. A task queued since the queue was found empty may have
			// been left to it, so it is passed on, and the budget it gives
			// back on to a shard that ran short.
			w := &self.wakeups
			p.kickLocked(w)
			p.mu.Unlock()
			w.run(p)
			p.backend.rescue(p)
			return
		}
		p.idle = append(p.idle, self)
		p.idleCount.Add(1)
		// A task queued after the queue was found empty may have been left
		// to this worker by a submitter that saw it running.
		w := &self.wakeups
		p.kickLocked(w)
		p.mu.Unlock()
		w.run(p)
		next := <-self.wake
		if next == retireWorker {
			// Retired by shrink, resize or stop, which counted it out.
			return
		}
		// Sent to its own shard, or to another that adopted it.
		p = p.backend.shards[next]
	}
}

// retireLocked takes up to n workers off the bottom of the idle stack, the
// ones parked longest, and counts them out. The caller tells them to leave
// once it has released the lock.
func (p *adaptivePool) retireLocked(n int) []*adaptiveWorker {
	n = min(n, len(p.idle))
	if n <= 0 {
		return nil
	}
	retired := make([]*adaptiveWorker, n)
	copy(retired, p.idle)
	remaining := copy(p.idle, p.idle[n:])
	clear(p.idle[remaining:])
	p.idle = p.idle[:remaining]
	p.idleCount.Add(int32(-n))
	p.count(int32(-n))
	p.lowIdle = min(p.lowIdle, remaining)
	return retired
}

func dismiss(workers []*adaptiveWorker) {
	for _, w := range workers {
		w.wake <- retireWorker
	}
}

// shrink retires half of the workers that stayed idle through the whole
// interval since the last call, keeping the pool at or above its floor.
func (p *adaptivePool) shrink() {
	p.mu.Lock()
	idle := p.lowIdle
	var retired []*adaptiveWorker
	if surplus := int(p.workers.Load()) - p.minWorkers; idle > 0 && surplus > 0 && !p.stopped.Load() {
		retired = p.retireLocked(min((idle+1)/2, surplus))
	}
	p.lowIdle = len(p.idle)
	p.mu.Unlock()
	dismiss(retired)
}

// resize moves the floor, once the backend has moved the ceiling. Raising the
// floor starts the missing workers at once; a ceiling lowered below the
// workers there are retires this shard's parked workers past its first now,
// while busy ones leave as they finish their task.
func (p *adaptivePool) resize(minWorkers int) {
	p.mu.Lock()
	p.minWorkers = minWorkers
	spawn := 0
	for !p.stopped.Load() && int(p.workers.Load()) < minWorkers && p.spawnReserve() {
		p.waking.Add(1)
		spawn++
	}
	retired := p.retireLocked(min(int(p.budget.excess()), int(p.workers.Load())-1))
	p.mu.Unlock()
	dismiss(retired)
	for ; spawn > 0; spawn-- {
		go p.worker(newAdaptiveWorker())
	}
}

func (p *adaptivePool) workerCount() int { return int(p.workers.Load()) }

// stop rejects new tasks and sends every parked worker to the queue, where
// each one runs what is left and then leaves, as the workers still running do
// once they find the queue empty. The backend waits for all of them.
func (p *adaptivePool) stop() {
	p.mu.Lock()
	p.stopped.Store(true)
	p.mu.Unlock()
	// Every submitter waiting for room is told the pool stopped.
	p.refuseWaiters()
	// A submission counts itself in before it looks at stopped, and stop
	// sets stopped before it looks at the count, so a submission either sees
	// stopped or is waited for here, and its task is queued before the
	// workers are told to drain.
	for p.submitting.Load() > 0 {
		runtime.Gosched()
	}
	p.mu.Lock()
	p.draining.Store(true)
	idle := p.idle
	p.idle = nil
	p.idleCount.Store(0)
	p.lowIdle = 0
	p.waking.Add(int32(len(idle)))
	p.mu.Unlock()
	for _, w := range idle {
		w.wake <- p.index
	}
}

//go:linkname procPin runtime.procPin
func procPin() int

//go:linkname procUnpin runtime.procUnpin
func procUnpin()
