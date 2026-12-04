//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package pprof_test

import (
	"io"
	stdhttp "net/http"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/middleware/pprof"
)

// serveOneWorker serves pprof on an engine named name whose handler pool has
// one worker, and returns the engine and its address. The tasks the test
// queues on the pool run once release is closed, before the engine stops.
func serveOneWorker(t *testing.T, name string, release chan struct{}) (*fib.Engine, string) {
	t.Helper()
	config := fib.DefaultConfig()
	// The handler pool is shared by the engines of one name, so this one
	// has a name of its own, and one worker.
	config.Name = name
	config.StreamWorkerCount = 1
	engine, err := fib.New(config, fib.Binding{Addr: "127.0.0.1:0",
		Handler: fibhttp.NewHandler(pprof.New()(fibhttp.HandlerFunc(func(*fibhttp.Context) {})))})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := engine.LocalAddr()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	t.Cleanup(func() {
		close(release)
		engine.Stop()
		<-done
		_ = engine.Close()
	})
	return engine, addr.String()
}

// A profile asked of a server whose handler pool has no room is answered
// 503 at once, rather than queued behind the requests it has yet to run.
func TestPprofBusyPool(t *testing.T) {
	release := make(chan struct{})
	engine, addr := serveOneWorker(t, "pprof-busy-test", release)
	pool := engine.HandlerPool()
	if pool == nil {
		t.Fatal("no handler pool")
	}
	for queued := 0; pool.TryGo(func() { <-release }); queued++ {
		if queued > 1<<20 {
			t.Fatal("the handler pool never filled")
		}
	}
	client := &stdhttp.Client{Timeout: 10 * time.Second}
	resp, err := client.Get("http://" + addr + pprof.DefaultPrefix + "/cmdline")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != stdhttp.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("status %d, Retry-After %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}
