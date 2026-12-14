package arpc

import (
	"sync"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
)

// benchServer runs an arpc server echoing the request body, on a loopback
// port of its own, and returns the port's address.
func benchServer(b *testing.B) string {
	b.Helper()
	s := NewServer()
	s.Handler.Handle("/echo", func(ctx *Context) { ctx.Write(ctx.Body()) })
	cfg := fib.DefaultConfig()
	cfg.LogSettings = false
	engine, err := fib.New(cfg, fib.Binding{Addr: "127.0.0.1:0", Handler: s})
	if err != nil {
		b.Fatal(err)
	}
	local, err := engine.LocalAddr()
	if err != nil {
		b.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	b.Cleanup(func() {
		engine.Stop()
		<-done
		_ = engine.Close()
	})
	return local.String()
}

// benchClient dials the server from an engine of its own, as the tests do.
func benchClient(b *testing.B, addr string) *Client {
	b.Helper()
	cfg := fib.DefaultConfig()
	cfg.LogSettings = false
	engine, err := fib.New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	b.Cleanup(func() {
		engine.Stop()
		<-done
		_ = engine.Close()
	})
	c, err := Dial(engine, "tcp", addr, 3*time.Second, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(c.Stop)
	return c
}

// BenchmarkCall measures one synchronous call: the request encoded, written,
// the echo read, the reply decoded.
func BenchmarkCall(b *testing.B) {
	addr := benchServer(b)
	c := benchClient(b, addr)
	var rsp string
	if err := c.Call("/echo", "hello", &rsp, time.Second); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := c.Call("/echo", "hello", &rsp, time.Second); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCallAsync measures a batch of 64 calls in flight together: the
// dispatch, the reply's dispatch to its callback and the callback's run.
func BenchmarkCallAsync(b *testing.B) {
	const batch = 64
	addr := benchServer(b)
	c := benchClient(b, addr)
	var rsp string
	warm := make(chan struct{})
	if err := c.CallAsync("/echo", "hello", func(ctx *Context, err error) {
		if err != nil {
			b.Error(err)
			return
		}
		close(warm)
	}, time.Second); err != nil {
		b.Fatal(err)
	}
	<-warm
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var wg sync.WaitGroup
		wg.Add(batch)
		for i := range batch {
			if err := c.CallAsync("/echo", "hello", func(ctx *Context, err error) {
				if err != nil {
					b.Error(err)
				}
				_ = ctx.Bind(&rsp)
				wg.Done()
			}, time.Second); err != nil {
				b.Fatal(err)
			}
			_ = i
		}
		wg.Wait()
	}
}
