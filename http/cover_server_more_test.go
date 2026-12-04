//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"io"
	"net"
	stdhttp "net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
)

// cvSmGet sends a GET of path on a connection of its own, and returns it for
// the caller to close.
func cvSmGet(t *testing.T, addr, path string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(conn, "GET "+path+" HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	return conn
}

// Once the engine has closed, a cancellation runs on a goroutine of its own.
func TestCoverServerMoreStoppedEnginePool(t *testing.T) {
	conns := make(chan *fib.Connection, 1)
	_, addr, stop := serveEngineStoppable(t, DefaultConfig(), func(c *Context) {
		conns <- c.Conn
		_ = c.Respond(stdhttp.StatusOK, "text/plain", nil)
	})
	conn := cvSmGet(t, addr, "/")
	defer conn.Close()
	var served *fib.Connection
	select {
	case served = <-conns:
	case <-time.After(10 * time.Second):
		t.Fatal("the request was not served")
	}
	stop()
	ran := make(chan struct{})
	cancelElsewhere(served, func() { close(ran) })
	select {
	case <-ran:
	case <-time.After(10 * time.Second):
		t.Fatal("the cancellation did not run")
	}
}

// A request without a body has nothing to splice.
func TestCoverServerMoreSpliceWithoutBody(t *testing.T) {
	results := make(chan bool, 1)
	addr := serveHTTP1(t, func(c *Context) {
		results <- c.SpliceBody(NewBodyWriter(1), func() {})
		_ = c.Respond(stdhttp.StatusOK, "text/plain", nil)
	})
	conn := cvSmGet(t, addr, "/")
	defer conn.Close()
	select {
	case spliced := <-results:
		if spliced {
			t.Fatal("a request without a body was spliced")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the request was not served")
	}
}

// A header block that arrives in CONTINUATION frames on a server with no
// header timeout is not timed.
func TestCoverServerMoreUntimedContinuation(t *testing.T) {
	config := DefaultConfig()
	config.ReadHeaderTimeout, config.ReadTimeout = 0, 0
	addr := serve(t, NewHandlerWithConfig(config, HandlerFunc(func(c *Context) {
		_ = c.Respond(200, "text/plain", []byte(c.Request.URL.Path))
	})))
	tc := dialH2(t, addr)
	block := tc.enc.Begin(nil)
	fields := get("/untimed")
	for i := 0; i < len(fields); i += 2 {
		block = tc.enc.AppendField(block, fields[i], fields[i+1], false)
	}
	tc.write(append(h2AppendFrameHeader(nil, h2FrameHeaders, h2FlagEndStream, 1, 1), block[0]))
	tc.write(append(h2AppendFrameHeader(nil, h2FrameContinuation, h2FlagEndHeaders, 1, len(block)-1), block[1:]...))
	if _, body := tc.response(1); string(body) != "/untimed" {
		t.Fatalf("body %q", body)
	}
}

// A write deadline set on an HTTP/2 stream whose response has all gone has
// nothing to bound.
func TestCoverServerMoreWriteDeadlineAfterResponse(t *testing.T) {
	results := make(chan error, 1)
	addr := serve(t, NewHandler(HandlerFunc(func(c *Context) {
		st := c.stream
		_ = c.Respond(200, "text/plain", []byte("done"))
		results <- st.setWriteDeadline(time.Now())
	})))
	tc := dialH2(t, addr)
	tc.headers(1, true, get("/")...)
	if _, body := tc.response(1); string(body) != "done" {
		t.Fatalf("body %q", body)
	}
	if err := cvH2sWait(t, results); err != nil {
		t.Fatalf("setWriteDeadline = %v", err)
	}
}

// A file cache that checks its files on every look keeps an entry whose file
// has not changed, and caches nothing of a file it cannot read.
func TestCoverServerMoreFileCacheChecks(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("AAAA"), 0o644); err != nil {
		t.Fatal(err)
	}
	fc, err := NewFileCache(FileCacheConfig{Root: dir, CheckInterval: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	first := fc.lookup(fileKey{"a.txt", noTwin})
	time.Sleep(time.Millisecond)
	if again := fc.lookup(fileKey{"a.txt", noTwin}); again != first || string(again.data) != "AAAA" {
		t.Fatalf("lookup = %+v, want the entry kept", again)
	}

	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		return // The file stays readable.
	}
	locked := filepath.Join(dir, "locked.txt")
	if err := os.WriteFile(locked, []byte("L"), 0o000); err != nil {
		t.Fatal(err)
	}
	if e := fc.lookup(fileKey{"locked.txt", noTwin}); e != nil {
		t.Fatalf("an unreadable file was cached: %+v", e)
	}
}

// An HTTP/2 connection whose request pool takes no more work has its writes
// flushed from the shared flush pool instead.
func TestCoverServerMoreFlushPastStoppedPool(t *testing.T) {
	stopped := cvH2fStoppedPool(t)
	var h *ServerHandler
	results := make(chan bool, 1)
	h = NewHandler(HandlerFunc(func(c *Context) {
		sc := newH2ServerConn(h, c.Conn, "")
		sc.flushPool = stopped
		sc.scheduleFlush()
		deadline := time.Now().Add(10 * time.Second)
		for sc.flushPending.Load() && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		results <- !sc.flushPending.Load()
		_ = c.Respond(stdhttp.StatusOK, "text/plain", nil)
	}))
	addr := serve(t, h)
	conn := cvSmGet(t, addr, "/")
	defer conn.Close()
	select {
	case flushed := <-results:
		if !flushed {
			t.Fatal("the flush never ran")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the request was not served")
	}
}
