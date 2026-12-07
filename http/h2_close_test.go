//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"io"
	stdhttp "net/http"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
)

// TestCloseLetsGoOfAnIdleHTTP2Connection checks that an engine closed while
// an HTTP/2 connection sits idle on it can be collected. The connection's
// idle timer, set for IdleTimeout once its last stream ended, holds the
// connection, and through it the engine, its pools and their queues; Close
// used to cut the connection without its OnClose, which stops the timer, so
// a closed engine stayed in memory until the timer fired, two minutes by
// default. A process that starts and closes servers, as tests do, piled up a
// megabyte or more for each until it ran short of memory.
//
// Stopping the timers was not the whole of it: a stopped timer stays in its
// processor's timer heap, its function with it, until the runtime next
// cleans that heap, which for one buried among later timers may be when it
// would have fired. The test used to shrink GOMAXPROCS to drop such zombies,
// which only works for the processors it destroys: the one left takes in
// every live timer of the others, which buries the zombies it already holds
// deeper still, and the arena job of runs 45053791527 and 47347640642 ran out
// the twenty seconds so. The connection's timers now hold only a target that
// OnClose cuts loose (see h2TimerTarget), which the test checks first, so
// that the wait measures the engine's own graph and nothing the runtime
// does with its timers.
func TestCloseLetsGoOfAnIdleHTTP2Connection(t *testing.T) {
	// Each flag is set once the object it names has been collected, so that
	// a failure says how far the collection got: the engine, the fib
	// connection the client used, and the HTTP/2 connection on it.
	var engineGone, connGone, h2Gone atomic.Bool
	func() {
		var served atomic.Pointer[h2ServerConn]
		config := fib.DefaultConfig()
		engine, err := fib.New(config, fib.Binding{Addr: "127.0.0.1:0", Handler: NewHandler(HandlerFunc(func(c *Context) {
			if c.stream != nil {
				served.Store(c.stream.sc)
			}
			_ = c.Respond(stdhttp.StatusOK, "text/plain", []byte("ok"))
		}))})
		if err != nil {
			t.Fatal(err)
		}
		addr, err := engine.LocalAddr()
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- engine.Run() }()

		var protocols stdhttp.Protocols
		protocols.SetUnencryptedHTTP2(true)
		transport := &stdhttp.Transport{Protocols: &protocols}
		client := &stdhttp.Client{Timeout: 5 * time.Second, Transport: transport}
		resp, err := client.Get("http://" + addr.String() + "/")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.ProtoMajor != 2 {
			t.Fatalf("served over %s, want HTTP/2", resp.Proto)
		}
		sc := served.Load()
		if sc == nil {
			t.Fatal("the handler ran without an HTTP/2 stream")
		}

		// The connection is idle, and stays open: the client keeps it.
		engine.Stop()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return within 10s of Stop")
		}
		if err := engine.Close(); err != nil {
			t.Fatal(err)
		}
		transport.CloseIdleConnections()

		// Close ran the connection's OnClose, which cut its timers loose.
		sc.lock()
		closed, timers := sc.closed, sc.timers
		sc.unlock()
		if !closed {
			t.Fatal("the HTTP/2 connection is still open after Close: its OnClose did not run")
		}
		if timers == nil {
			t.Fatal("the idle connection's timers do not go through a target")
		}
		if timers.sc.Load() != nil {
			t.Fatal("the closed connection's timers still hold it")
		}
		runtime.AddCleanup(engine, func(b *atomic.Bool) { b.Store(true) }, &engineGone)
		runtime.AddCleanup(sc.conn, func(b *atomic.Bool) { b.Store(true) }, &connGone)
		runtime.AddCleanup(sc, func(b *atomic.Bool) { b.Store(true) }, &h2Gone)
	}()
	// Twenty seconds rather than five: the coverage job runs the whole
	// module with atomic counters and shares the runner, and a collector
	// pass that needs a few cycles can miss a five-second window without the
	// connection being reachable.
	start := time.Now()
	deadline := start.Add(20 * time.Second)
	cycles := 0
	for !engineGone.Load() && time.Now().Before(deadline) {
		runtime.GC()
		cycles++
		time.Sleep(20 * time.Millisecond)
	}
	if !engineGone.Load() {
		t.Fatalf("the closed engine is still reachable after %d collections in %v: something it served holds on to it "+
			"(the fib connection collected: %v, its HTTP/2 connection collected: %v; fib goroutines: %s)",
			cycles, time.Since(start).Round(time.Millisecond), connGone.Load(), h2Gone.Load(), fibStacks())
	}
}
