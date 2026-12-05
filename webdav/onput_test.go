//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// putEnd is one call of Handler.OnPut.
type putEnd struct {
	name string
	n    int64
	err  error
}

// TestOnPut checks that OnPut is called once for each PUT that reaches its
// temporary file: with the bytes taken and nil when it replaced the target,
// and with an error when it was given up, past MaxPutBytes or for a client
// gone mid-body; and not for a PUT refused before.
func TestOnPut(t *testing.T) {
	for _, stream := range []bool{false, true} {
		ends := make(chan putEnd, 16)
		h := &Handler{FileSystem: NewMemFS(), MaxPutBytes: 1 << 10,
			OnPut: func(name string, n int64, err error) { ends <- putEnd{name, n, err} }}
		config := fibhttp.DefaultConfig()
		config.StreamRequestBody = stream
		config.StreamRequestBodyThreshold = 0
		base := serve(t, h, config)
		c := newClient(t, base, false)
		next := func() putEnd {
			t.Helper()
			select {
			case e := <-ends:
				return e
			case <-time.After(testTimeout):
				t.Fatalf("stream=%v: OnPut not called", stream)
			}
			return putEnd{}
		}

		c.expect(201, "PUT", "/f", nil, "hello")
		if e := next(); e.name != "/f" || e.n != 5 || e.err != nil {
			t.Fatalf("stream=%v: %+v", stream, e)
		}
		c.expect(409, "PUT", "/no/f", nil, "x")
		c.expect(413, "PUT", "/f", nil, strings.Repeat("x", 2<<10))

		// Chunked past the limit: given up once it is reached.
		conn := rawPut(t, base, "/g", "Transfer-Encoding: chunked\r\n", fmt.Sprintf("%x\r\n%s\r\n0\r\n\r\n", 2<<10, strings.Repeat("y", 2<<10)), true)
		if e := next(); e.name != "/g" || e.err == nil || stream && e.n <= 1<<10 {
			t.Fatalf("stream=%v: past the limit: %+v", stream, e)
		}
		_ = conn.Close()

		// A client gone mid-body.
		if stream {
			conn := rawPut(t, base, "/h", "Content-Length: 1000\r\n", strings.Repeat("z", 100), false)
			time.Sleep(50 * time.Millisecond)
			_ = conn.Close()
			if e := next(); e.name != "/h" || e.err == nil {
				t.Fatalf("a client gone: %+v", e)
			}
		}
		select {
		case e := <-ends:
			t.Fatalf("stream=%v: OnPut called once more: %+v", stream, e)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// rawPut sends a PUT of target with header lines and body on a connection
// of its own, and returns the connection; with wait, it reads the answer's
// status line first.
func rawPut(t *testing.T, base, target, header, body string, wait bool) net.Conn {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(testTimeout))
	if _, err := fmt.Fprintf(conn, "PUT %s HTTP/1.1\r\nHost: %s\r\n%s\r\n%s", target, u.Host, header, body); err != nil {
		t.Fatal(err)
	}
	if wait {
		buf := make([]byte, 12)
		if _, err := conn.Read(buf); err != nil || !strings.HasPrefix(string(buf), "HTTP/1.1 413") {
			t.Fatalf("PUT %s: %q, %v", target, buf, err)
		}
	}
	return conn
}

// TestMemLSSetMaxLocks checks that SetMaxLocks bounds the locks of a MemLS
// in use, keeping those already held, and that Len counts the live ones.
func TestMemLSSetMaxLocks(t *testing.T) {
	ls := NewMemLS()
	now := time.Now()
	for i := range 3 {
		if _, err := ls.Create(now, LockDetails{Root: fmt.Sprintf("/%d", i), Duration: time.Minute}); err != nil {
			t.Fatal(err)
		}
	}
	ls.SetMaxLocks(2)
	if _, err := ls.Create(now, LockDetails{Root: "/x", Duration: time.Minute}); err != ErrTooManyLocks {
		t.Fatalf("past the bound: %v", err)
	}
	if n := ls.Len(now); n != 3 {
		t.Fatalf("Len %d, want 3", n)
	}
	if n := ls.Len(now.Add(2 * time.Minute)); n != 0 {
		t.Fatalf("Len after the locks expired %d", n)
	}
	ls.SetMaxLocks(0)
	if _, err := ls.Create(now.Add(2*time.Minute), LockDetails{Root: "/x", Duration: time.Minute}); err != nil {
		t.Fatal(err)
	}
}
