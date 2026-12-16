//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"fmt"
	"sync/atomic"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/streampool"
	"github.com/lesismal/fib/taskpool"
)

// StreamPool runs the request handlers of a multiplexed protocol away from
// the goroutines that read its connections. Each connection keeps a
// StreamGate of its own and passes it to Run for every request.
//
// The handlers run on the handler pool of the engine the connection came
// from (see fib.Engine.HandlerPool): the engine's own pool of workers when
// its rounds run on its pollers, and otherwise the stream pool of its name,
// "<Name>-streams", so a server whose connections come from several engines
// runs each one's handlers on that engine's pool.
//
// A nil *StreamPool runs every request on the calling goroutine, which is
// what NewStreamPool returns for a configuration that asks for no pool, so
// a server never has to test for one.
type StreamPool struct {
	// limit is StreamPoolConfig.MaxConcurrentHandlers.
	limit int
}

// NewStreamPool returns the pool config describes, or nil when config leaves
// the handlers on the goroutine that reads their connection.
func NewStreamPool(config StreamPoolConfig) *StreamPool {
	if config.Disable || config.MaxConcurrentHandlers == 1 {
		return nil
	}
	return &StreamPool{limit: config.MaxConcurrentHandlers}
}

// poolFor returns the pool conn's requests run on, looking it up the first
// time the connection asks and keeping it on gate after that. Once the
// engine has closed it is a pool that has stopped, which takes no work, and
// the request is then served by its reader.
func (p *StreamPool) poolFor(gate *StreamGate, conn *fib.Connection) *taskpool.TaskPool {
	if gate.pool == nil {
		gate.pool = handlerPool(conn)
	}
	return gate.pool
}

// handlerPool is the pool the handlers of conn's requests run on; see
// fib.Engine.HandlerPool. A request with no connection runs on the stream
// pool of DefaultName.
func handlerPool(conn *fib.Connection) *taskpool.TaskPool {
	if conn != nil {
		return conn.Engine().HandlerPool()
	}
	sizing := fib.DefaultStreamPoolSizing(taskpool.ModeAdaptive)
	return streampool.Get(fib.DefaultName, sizing.WorkerCount, sizing.MaxEvents)
}

// StreamGate is one connection's share of a StreamPool: it counts the
// requests of that connection the pool is running, which is what a
// per-connection limit is measured against. A connection keeps one, by
// value, and passes it to every Run.
type StreamGate struct {
	running atomic.Int64
	// pool is the pool the connection's requests run on, once the first of
	// them has looked it up. Only the connection's reader touches it.
	pool *taskpool.TaskPool
	// ownFlush says the connection flushes what its requests send itself,
	// so that a request the pool ran leaves its response to that rather
	// than flushing the connection on its own; see h2ServerConn.sendLocked.
	ownFlush bool
}

// Running is how many of the connection's requests the pool is running now.
// The handler on the connection's own reader, which a connection at its
// limit runs there, is not one of them.
func (g *StreamGate) Running() int { return int(g.running.Load()) }

// Run serves one request. It hands fn to the pool while the connection is
// under its limit, and runs fn itself once the connection is at it, which is
// what enforces the limit: the caller is the goroutine that reads the
// connection, and it reads nothing more until fn returns.
//
// conn is flushed after a request the pool ran, since that response was
// written outside the read round that would otherwise carry it to the
// socket; a request run here is left to the caller's own round.
func (p *StreamPool) Run(gate *StreamGate, conn *fib.Connection, fn func()) {
	if !p.admit(gate) {
		fn()
		return
	}
	p.submit(p.poolFor(gate, conn), &streamTask{gate: gate, conn: conn, fn: fn})
}

// Serve serves the request r holds with handler, as Run does a function that
// calls Serve with r's Context, but without allocating: what the pool keeps
// of the request while it waits for a worker is in r. Get the Context from
// r.Context first.
func (p *StreamPool) Serve(gate *StreamGate, conn *fib.Connection, handler Handler, r *StreamRequest) {
	if !p.admit(gate) {
		serveOnReader(handler, &r.context)
		return
	}
	// The handler holds the request from here rather than from when a worker
	// runs it: a reset in between would otherwise find nothing holding the
	// request and end it, giving its body back and its StreamRequest to the
	// protocol to recycle, under a task still waiting to serve them. Held, a
	// cancellation reaches the handler as it would one already running.
	r.context.begin(false, false)
	r.task = streamTask{gate: gate, conn: conn, handler: handler, context: &r.context}
	p.submit(p.poolFor(gate, conn), &r.task)
}

// serveContext is Serve for a Context no StreamRequest holds.
func (p *StreamPool) serveContext(gate *StreamGate, conn *fib.Connection, handler Handler, c *Context) {
	if !p.admit(gate) {
		serveOnReader(handler, c)
		return
	}
	c.begin(false, false)
	p.submit(p.poolFor(gate, conn), &streamTask{gate: gate, conn: conn, handler: handler, context: c})
}

// StreamBatch holds requests of one connection that Queue has admitted to a
// StreamPool, until Submit hands them to its workers together. A burst of
// requests handed over as one batch lands on one shard of the pool, in
// order, and is taken off it by the same few workers, so its responses are
// written close together, which a protocol that packs them into packets
// makes use of; handed over one at a time, they go to shards whose queues
// differ, and finish as far apart as those queues are. A connection keeps
// one batch, by value, used only by the goroutine that reads it.
type StreamBatch struct {
	tasks []taskpool.Task
	// pool is where the queued tasks go, which Queue sets from the gate.
	pool *taskpool.TaskPool
}

// Queue is Serve for a request that goes to the pool with the others queued
// on b, once Submit is called. A request the connection's limit keeps off the
// pool is served at once, as Serve serves it, after those queued ahead of it
// are submitted.
func (p *StreamPool) Queue(b *StreamBatch, gate *StreamGate, conn *fib.Connection, handler Handler, r *StreamRequest) {
	if !p.admit(gate) {
		p.Submit(b)
		serveOnReader(handler, &r.context)
		return
	}
	r.context.begin(false, false)
	r.task = streamTask{gate: gate, conn: conn, handler: handler, context: &r.context}
	b.pool = p.poolFor(gate, conn)
	b.tasks = append(b.tasks, &r.task)
}

// Submit hands the requests queued on b to the pool, in order.
func (p *StreamPool) Submit(b *StreamBatch) {
	if len(b.tasks) == 0 {
		return
	}
	n := b.pool.GoTasks(b.tasks)
	for _, task := range b.tasks[n:] {
		// The pool has stopped taking work; the request is served here.
		task.(*streamTask).run()
	}
	clear(b.tasks)
	b.tasks = b.tasks[:0]
}

// admit reports whether a request of the connection gate counts for goes to
// the pool, counting it if so, or has to be served by the caller: when there
// is no pool, or the connection is at its limit.
func (p *StreamPool) admit(gate *StreamGate) bool {
	if p == nil {
		return false
	}
	if p.limit <= 0 {
		gate.running.Add(1)
		return true
	}
	for {
		running := gate.running.Load()
		if running+1 >= int64(p.limit) {
			return false
		}
		if gate.running.CompareAndSwap(running, running+1) {
			return true
		}
	}
}

// submit hands an admitted request to pool.
func (p *StreamPool) submit(pool *taskpool.TaskPool, task *streamTask) {
	if !pool.GoTask(task) {
		// The pool has stopped taking work; the request is served here.
		task.run()
	}
}

// streamTask is one request on the pool: fn, or handler serving context.
type streamTask struct {
	gate    *StreamGate
	conn    *fib.Connection
	fn      func()
	handler Handler
	context *Context
}

func (t *streamTask) RunTask() { t.run() }

// ShardKey implements taskpool.ShardKeyer: the connection the request is on,
// so a connection's streams run on one shard of the handlers' pool. A task
// with no connection (an internal callback) has no key and is assigned by
// the submitter's P.
func (t *streamTask) ShardKey() uint32 {
	if t.conn == nil {
		return 0
	}
	return t.conn.ShardKey()
}

// run serves the request and gives back the connection's slot. A handler
// that panics ends its connection, as one that panics on the connection's
// own worker does, since the engine is not there to do it: the panic reaches
// the pool afterwards, where a panic handler can see it.
//
// Nothing of t is read once the request is served: t lives in the request's
// StreamRequest, which a protocol that recycles its streams may have handed
// to another request by then.
func (t *streamTask) run() {
	gate, conn := t.gate, t.conn
	defer func() {
		gate.running.Add(-1)
		if recovered := recover(); recovered != nil {
			if conn != nil {
				conn.CloseWithError(fmt.Errorf("handler panic: %v", recovered))
			}
			panic(recovered)
		}
		if conn != nil && !gate.ownFlush {
			_ = conn.Flush()
		}
	}()
	if t.fn != nil {
		t.fn()
		return
	}
	serveRequest(t.handler, t.context)
}

// runOnStreams runs fn on the pool conn's request handlers run on (see
// handlerPool), or here once the engine has closed. It carries the body
// callbacks that no read of the connection will: a body already here when
// OnBody is called away from its handler, and a body whose request has
// ended under it — a connection closing, or a stream reset. Those never get
// a goroutine of their own.
//
// The caller may be a handler, or a body callback, running on that very
// pool, and a task must never submit to its own pool (see
// taskpool.TaskPool.Go), so the loop that serves conn submits fn instead;
// see handOn. The connection's reader, which runs on no such pool, uses
// runOnStreamsFromReader.
func runOnStreams(conn *fib.Connection, fn func()) {
	if !handOn(conn, handlerPool(conn), fn) {
		fn()
	}
}

// runOnStreamsFromReader is runOnStreams for the connection's reader, an
// engine worker, which submits fn to the pool itself and may wait for room
// there: no task of that pool ever waits on an engine worker.
func runOnStreamsFromReader(conn *fib.Connection, fn func()) {
	if !handlerPool(conn).Go(fn) {
		fn()
	}
}

// cancelElsewhere runs fn, a cancellation found under a lock its callback
// may take, on the pool conn's request handlers run on, or on a goroutine of
// its own once the engine has closed: never here. As with runOnStreams, the
// loop that serves conn submits it.
func cancelElsewhere(conn *fib.Connection, fn func()) {
	if !handOn(conn, handlerPool(conn), fn) {
		go fn()
	}
}

// handOn runs fn on pool, submitted by the loop that serves conn rather than
// by the caller (see fib.Connection.Hand), and reports false once the engine
// has closed. With no connection there is no loop to ask, and a goroutine of
// its own submits fn, which is no worker of any pool either.
func handOn(conn *fib.Connection, pool *taskpool.TaskPool, fn func()) bool {
	if conn == nil {
		go func() {
			if !pool.Go(fn) {
				fn()
			}
		}()
		return true
	}
	return conn.Hand(pool, fn)
}
