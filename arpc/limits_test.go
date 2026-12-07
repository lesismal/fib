//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package arpc

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesismal/fib/taskpool"
)

func TestConcurrencyLimitSettings(t *testing.T) {
	h := NewHandler()
	if h.MaxConcurrentStreams() != DefaultMaxConcurrentStreams || h.MaxConcurrentRequests() != DefaultMaxConcurrentRequests {
		t.Fatalf("defaults %d, %d", h.MaxConcurrentStreams(), h.MaxConcurrentRequests())
	}
	h.SetMaxConcurrentStreams(3)
	h.SetMaxConcurrentRequests(5)
	if h.MaxConcurrentStreams() != 3 || h.MaxConcurrentRequests() != 5 {
		t.Fatalf("set %d, %d", h.MaxConcurrentStreams(), h.MaxConcurrentRequests())
	}
	if c := h.Clone(); c.MaxConcurrentStreams() != 3 || c.MaxConcurrentRequests() != 5 {
		t.Fatal("Clone lost the limits")
	}
	if (&Handler{}).MaxConcurrentStreams() != DefaultMaxConcurrentStreams || (&Handler{}).MaxConcurrentRequests() != DefaultMaxConcurrentRequests {
		t.Fatal("a zero Handler has no limits")
	}
	h.SetMaxConcurrentStreams(0)
	h.SetMaxConcurrentRequests(-1)
	if h.MaxConcurrentStreams() != DefaultMaxConcurrentStreams || h.MaxConcurrentRequests() != DefaultMaxConcurrentRequests {
		t.Fatal("zero or less did not restore the defaults")
	}
}

// TestMaxConcurrentRequests floods a slow asynchronous method: past the limit
// a request is refused with ErrTooManyRequests at once, rather than taking
// another worker, while the connection keeps being served, and once the slow
// requests are done the method takes requests again.
func TestMaxConcurrentRequests(t *testing.T) {
	const limit = 2
	release := make(chan struct{})
	entered := make(chan struct{}, limit)
	var notified atomic.Int32
	s := NewServer()
	s.Handler.SetMaxConcurrentRequests(limit)
	s.Handler.Handle("/block", func(ctx *Context) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-time.After(10 * time.Second):
		}
		_ = ctx.Write("done")
	})
	s.Handler.Handle("/notify", func(*Context) { notified.Add(1) })
	s.Handler.Handle("/sync", func(ctx *Context) { _ = ctx.Write("sync") }, false)
	c := dial(t, startServer(t, s), nil)

	blocked := make(chan error, limit)
	for range limit {
		go func() { blocked <- c.Call("/block", nil, nil, 10*time.Second) }()
	}
	for range limit {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatal("the slow requests did not start")
		}
	}
	err := c.Call("/block", nil, nil, 5*time.Second)
	if err == nil || err.Error() != ErrTooManyRequests.Error() {
		close(release)
		t.Fatalf("a request past the limit got %v, want %v", err, ErrTooManyRequests)
	}
	// A notify past the limit is dropped; a method run where the connection
	// is read is not counted.
	if err := c.Notify("/notify", nil, time.Second); err != nil {
		t.Fatal(err)
	}
	var rsp string
	if err := c.Call("/sync", nil, &rsp, 5*time.Second); err != nil || rsp != "sync" {
		close(release)
		t.Fatalf("a synchronous method at the limit: %q, %v", rsp, err)
	}
	if notified.Load() != 0 {
		t.Fatal("a notify past the limit ran")
	}
	close(release)
	for range limit {
		if err := <-blocked; err != nil {
			t.Fatal(err)
		}
	}
	// The slots are given back once the handlers are done.
	deadline := time.Now().Add(5 * time.Second)
	for {
		// The handler's slot is given back just after its response is
		// sent, so the next request may still find it taken.
		select {
		case <-entered:
		default:
		}
		err := c.Call("/block", nil, &rsp, 5*time.Second)
		if err == nil && rsp == "done" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after the slow requests ended: %q, %v", rsp, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestMaxConcurrentStreams opens more Streams than the limit, each with one
// message and no EOF: those past it get an EOF at once and their handler
// does not run, and once a Stream is closed another may open.
func TestMaxConcurrentStreams(t *testing.T) {
	const limit = 2
	var started atomic.Int32
	s := NewServer()
	s.Handler.SetMaxConcurrentStreams(limit)
	s.Handler.HandleStream("/hold", func(st *Stream) {
		started.Add(1)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for {
			var m string
			if err := st.RecvContext(ctx, &m); err != nil {
				_ = st.SendAndClose("bye")
				return
			}
			_ = st.Send(m)
		}
	})
	serverSide := make(chan *Client, 1)
	s.Handler.HandleConnected(func(c *Client) { serverSide <- c })
	c := dial(t, startServer(t, s), nil)
	var sc *Client
	select {
	case sc = <-serverSide:
	case <-time.After(5 * time.Second):
		t.Fatal("not connected")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var open []*Stream
	for i := range limit {
		st := c.NewStream("/hold")
		if err := st.Send("hi"); err != nil {
			t.Fatal(err)
		}
		var got string
		if err := st.RecvContext(ctx, &got); err != nil || got != "hi" {
			t.Fatalf("stream %d: %q, %v", i, got, err)
		}
		open = append(open, st)
	}
	for range 20 {
		extra := c.NewStream("/hold")
		if err := extra.Send("hi"); err != nil {
			t.Fatal(err)
		}
		var got string
		if err := extra.RecvContext(ctx, &got); err != io.EOF {
			t.Fatalf("a Stream past the limit got %q, %v, want io.EOF", got, err)
		}
		extra.CloseSend()
	}
	if n := started.Load(); n != limit {
		t.Fatalf("%d handlers ran, want %d", n, limit)
	}
	sc.mu.Lock()
	n := len(sc.streamRemote)
	sc.mu.Unlock()
	if n != limit {
		t.Fatalf("the server holds %d Streams, want %d", n, limit)
	}

	// Closing one makes room for another.
	open[0].CloseSend()
	var got string
	if err := open[0].RecvContext(ctx, &got); err != nil || got != "bye" {
		t.Fatalf("closing: %q, %v", got, err)
	}
	for {
		st := c.NewStream("/hold")
		if err := st.Send("again"); err != nil {
			t.Fatal(err)
		}
		err := st.RecvContext(ctx, &got)
		st.CloseSend()
		if err == nil && got == "again" {
			break
		}
		if err != io.EOF {
			t.Fatalf("after one closed: %q, %v", got, err)
		}
		// The server may not have seen the first Stream's end yet.
		time.Sleep(10 * time.Millisecond)
	}
}

// fullPool is a task pool whose queue is always full, or which has stopped:
// it turns away every task offered with TryGo. What it is given with GoTask,
// which the engine hands it the connected callback with, runs on a goroutine
// of its own; a handler given so would be counted as run.
type fullPool struct {
	stopped atomic.Bool
	offered atomic.Int32
}

func (p *fullPool) GoTask(task taskpool.Task) bool {
	go task.RunTask()
	return true
}

func (p *fullPool) GoTasks(tasks []taskpool.Task) int {
	for _, task := range tasks {
		go task.RunTask()
	}
	return len(tasks)
}

func (p *fullPool) TryGo(func()) bool {
	p.offered.Add(1)
	return false
}

func (p *fullPool) Stopped() bool { return p.stopped.Load() }

// TestFullPoolRefuses gives the handlers a pool whose queue is full: the
// reader does not wait for room, a request is refused with ErrServerBusy, a
// Stream with an EOF, and the connection goes on serving.
func TestFullPoolRefuses(t *testing.T) {
	pool := &fullPool{}
	var ran atomic.Int32
	s := NewServer()
	s.Handler.SetTaskPool(pool)
	s.Handler.Handle("/async", func(ctx *Context) { ran.Add(1); _ = ctx.Write("a") })
	s.Handler.Handle("/sync", func(ctx *Context) { _ = ctx.Write("s") }, false)
	s.Handler.HandleStream("/stream", func(st *Stream) { ran.Add(1) })
	serverSide := make(chan *Client, 1)
	s.Handler.HandleConnected(func(c *Client) { serverSide <- c })
	c := dial(t, startServer(t, s), nil)
	var sc *Client
	select {
	case sc = <-serverSide:
	case <-time.After(5 * time.Second):
		t.Fatal("not connected")
	}

	for range 3 {
		err := c.Call("/async", nil, nil, 5*time.Second)
		if err == nil || err.Error() != ErrServerBusy.Error() {
			t.Fatalf("a request the pool turned away got %v, want %v", err, ErrServerBusy)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st := c.NewStream("/stream")
	if err := st.Send("x"); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := st.RecvContext(ctx, &got); err != io.EOF {
		t.Fatalf("a Stream the pool turned away got %q, %v, want io.EOF", got, err)
	}
	var rsp string
	if err := c.Call("/sync", nil, &rsp, 5*time.Second); err != nil || rsp != "s" {
		t.Fatalf("the connection after the refusals: %q, %v", rsp, err)
	}
	if ran.Load() != 0 || pool.offered.Load() != 4 {
		t.Fatalf("%d handlers ran, %d offered", ran.Load(), pool.offered.Load())
	}
	sc.mu.Lock()
	n := len(sc.streamRemote)
	sc.mu.Unlock()
	if n != 0 || sc.inflight.Load() != 0 {
		t.Fatalf("%d Streams, %d requests left on the server", n, sc.inflight.Load())
	}

	// A pool that has stopped, as one does once its engine closes, has the
	// handler run where the connection is read, as before.
	pool.stopped.Store(true)
	if err := c.Call("/async", nil, &rsp, 5*time.Second); err != nil || rsp != "a" {
		t.Fatalf("with the pool stopped: %q, %v", rsp, err)
	}
	if sc.inflight.Load() != 0 {
		t.Fatalf("%d requests left on the server", sc.inflight.Load())
	}
}
