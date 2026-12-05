//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// logRecorder is a Handler.Logger that keeps what it is told.
type logRecorder struct {
	mu   sync.Mutex
	errs []error
}

func (l *logRecorder) log(_ *fibhttp.Context, err error) {
	l.mu.Lock()
	l.errs = append(l.errs, err)
	l.mu.Unlock()
}

// has reports whether an error that is target, or whose text holds text, was
// logged.
func (l *logRecorder) has(target error, text string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, err := range l.errs {
		if target != nil && errors.Is(err, target) || text != "" && strings.Contains(err.Error(), text) {
			return true
		}
	}
	return false
}

// putRecorder is a Handler.OnPut that keeps the errors it is told.
type putRecorder struct {
	mu   sync.Mutex
	errs []error
}

func (p *putRecorder) onPut(_ string, _ int64, err error) {
	p.mu.Lock()
	p.errs = append(p.errs, err)
	p.mu.Unlock()
}

func (p *putRecorder) has(target error) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, err := range p.errs {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

const setProp = `<?xml version="1.0"?><D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><x xmlns="urn:x">1</x></D:prop></D:set></D:propertyupdate>`

// TestHandlerEdges checks answers to requests the Handler refuses or
// cannot serve.
func TestHandlerEdges(t *testing.T) {
	c := newClient(t, serve(t, &Handler{}, fibhttp.DefaultConfig()), false)
	c.expect(500, "GET", "/", nil, "")

	c, _ = setup(t)
	c.expect(201, "PUT", "/f", nil, "data")
	c.expect(502, "COPY", "/f", map[string]string{"Destination": "%zz"}, "")
	c.expect(400, "COPY", "/f", map[string]string{"Destination": "/g", "Overwrite": "x"}, "")
	if resp, _ := c.expect(200, "OPTIONS", "/f", nil, ""); resp.Header.Get("Allow") != allowed(true, false) {
		t.Fatalf("Allow of a file: %q", resp.Header.Get("Allow"))
	}
	c.expect(201, "MKCOL", "/d", nil, "")
	c.expect(201, "MKCOL", "/d/sub", nil, "")
	if _, body := c.expect(200, "GET", "/d/", nil, ""); !strings.Contains(body, `href="sub/"`) {
		t.Fatalf("listing: %s", body)
	}

	c = newClient(t, serve(t, &Handler{FileSystem: NewMemFS(), MaxLockTimeout: -1, MaxXMLBytes: 16}, fibhttp.DefaultConfig()), false)
	c.expect(201, "PUT", "/f", nil, "data")
	big := strings.Repeat(" ", 64)
	c.expect(413, "PROPFIND", "/f", map[string]string{"Depth": "0"}, big)
	c.expect(413, "PROPPATCH", "/f", nil, big)
	c.expect(413, "LOCK", "/f", nil, big)
	c = newClient(t, serve(t, &Handler{FileSystem: NewMemFS(), MaxLockTimeout: -1}, fibhttp.DefaultConfig()), false)
	if _, body := c.expect(201, "LOCK", "/f", map[string]string{"Timeout": "Infinite"}, exclusiveLock); !strings.Contains(body, "<D:timeout>Infinite</D:timeout>") {
		t.Fatalf("infinite lock: %s", body)
	}
}

// TestStreamedXMLTooLarge sends an XML body past MaxXMLBytes in pieces.
func TestStreamedXMLTooLarge(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	c := newClient(t, serve(t, &Handler{FileSystem: NewMemFS(), MaxXMLBytes: 16}, config), false)
	c.expect(201, "PUT", "/f", nil, "data")
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
	done := c.send("PROPPATCH", "/f", nil, pr)
	go func() {
		for range 4 {
			if _, err := pw.Write([]byte(strings.Repeat(" ", 32))); err != nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		_ = pw.Close()
	}()
	select {
	case r := <-done:
		if r.err == nil && r.status != 413 {
			t.Fatalf("PROPPATCH past the limit: %d %s", r.status, r.body)
		}
	case <-time.After(testTimeout):
		t.Fatal("PROPPATCH past the limit: no answer")
	}
}

// TestFileSystemFailures checks the answers to FileSystem calls that fail
// where a request does not expect them to.
func TestFileSystemFailures(t *testing.T) {
	ctx := context.Background()
	mem := NewMemFS()
	for _, name := range []string{"/noopen", "/plain", "/badprops"} {
		memPut(t, mem, name, "x")
	}
	for _, name := range []string{"/list", "/tmpfail"} {
		if err := mem.Mkdir(ctx, name, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	denied := func(name string) error { return &os.PathError{Op: "open", Path: name, Err: os.ErrPermission} }
	fs := &hookFS{FileSystem: mem, open: func(name string, flag int) (File, error) {
		switch {
		case name == "/noopen":
			return nil, denied(name)
		case name == "/nocreate" && flag&os.O_CREATE != 0:
			return nil, denied(name)
		case path.Dir(name) == "/tmpfail" && isTempMember(path.Base(name)):
			return nil, errDisk
		case name == "/list":
			return &hookFile{readdir: func(int) ([]os.FileInfo, error) { return nil, errDisk }}, nil
		case name == "/plain" || name == "/badprops":
			f, err := mem.OpenFile(ctx, name, flag, 0)
			if err != nil {
				return nil, err
			}
			if name == "/plain" {
				return &hookFile{File: f}, nil
			}
			return badPropsFile{f}, nil
		}
		return nil, errPass
	}}
	c := newClient(t, serve(t, &Handler{FileSystem: fs}, fibhttp.DefaultConfig()), false)
	c.expect(403, "GET", "/noopen", nil, "")
	c.expect(500, "GET", "/list/", nil, "")
	c.expect(500, "PUT", "/tmpfail/f", nil, "x")
	// LOCK of an unmapped URL that cannot be created gives the lock back.
	c.expect(403, "LOCK", "/nocreate", nil, exclusiveLock)
	c.expect(403, "LOCK", "/nocreate", nil, exclusiveLock)
	for name, status := range map[string]string{"/noopen": "403", "/plain": "403", "/badprops": "500"} {
		_, body := c.expect(207, "PROPPATCH", name, nil, setProp)
		if !strings.Contains(body, "HTTP/1.1 "+status) {
			t.Errorf("PROPPATCH %s: %s", name, body)
		}
	}
}

// TestLockSystemFailures checks each LockSystem call that fails on its own:
// a lock that cannot be read, looked up, refreshed or removed.
func TestLockSystemFailures(t *testing.T) {
	ls := newCtlLS()
	var logs logRecorder
	h := &Handler{FileSystem: NewMemFS(), LockSystem: ls, Logger: logs.log, Principal: func(*fibhttp.Context) string { return "u" }}
	c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
	c.expect(201, "PUT", "/f", nil, "data")
	resp, _ := c.expect(200, "LOCK", "/f", nil, exclusiveLock)
	token := strings.Trim(resp.Header.Get("Lock-Token"), "<>")
	tokenIf := map[string]string{"If": "(<" + token + ">)"}
	// The first list holds without asking the LockSystem, and the second
	// submits the token.
	notIf := map[string]string{"If": `(Not ["nope"]) (<` + token + ">)"}
	lockToken := map[string]string{"Lock-Token": "<" + token + ">"}

	ls.fail("get", ErrLockSystemUnavailable)
	c.expect(503, "PUT", "/f", notIf, "two")
	ls.fail("get", nil)

	ls.fail("lookup", errStoreDown)
	c.expect(503, "PUT", "/f", tokenIf, "two")
	if !logs.has(errStoreDown, "") {
		t.Error("the failed lookup is not logged")
	}
	c.expect(503, "LOCK", "/f", notIf, "")
	ls.fail("lookup", nil)

	ls.fail("refresh", ErrLockSystemUnavailable)
	c.expect(503, "LOCK", "/f", tokenIf, "")
	ls.fail("refresh", errDisk)
	c.expect(412, "LOCK", "/f", tokenIf, "")
	ls.fail("refresh", nil)

	ls.fail("unlock", ErrLockSystemUnavailable)
	c.expect(503, "UNLOCK", "/f", lockToken, "")
	ls.fail("unlock", errDisk)
	c.expect(409, "UNLOCK", "/f", lockToken, "")

	// A DELETE goes ahead though the lock it takes with it cannot be
	// removed, which is logged.
	ls.fail("unlock", ErrLockSystemUnavailable)
	c.expect(204, "DELETE", "/f", tokenIf, "")
	if !logs.has(nil, "left to expire") {
		t.Error("the lock left behind is not logged")
	}
}

// TestOffloadSendEdges checks GET and HEAD with Offload: preconditions and
// ranges settled without the file, the file sent by SendFile from a Dir, and
// files that fail.
func TestOffloadSendEdges(t *testing.T) {
	mem := NewMemFS()
	memPut(t, mem, "/f", "0123456789")
	memPut(t, mem, "/empty", "")
	var closed atomic.Int32
	fs := &hookFS{FileSystem: mem,
		stat: func(name string) (os.FileInfo, error) {
			if name == "/noseek" || name == "/short" {
				return fakeInfo{name: name[1:], size: 100}, nil
			}
			return nil, errPass
		},
		open: func(name string, _ int) (File, error) {
			closer := func() error { closed.Add(1); return nil }
			switch name {
			case "/noseek":
				return &hookFile{close: closer, seek: func(int64, int) (int64, error) { return 0, errDisk }}, nil
			case "/short":
				return &hookFile{close: closer, seek: func(o int64, _ int) (int64, error) { return o, nil },
					read: func([]byte) (int, error) { return 0, errDisk }}, nil
			}
			return nil, errPass
		},
	}
	pool := newTestPool(t, 2)
	var logs logRecorder
	c := newClient(t, serve(t, &Handler{FileSystem: fs, Offload: pool.offload, Logger: logs.log}, fibhttp.DefaultConfig()), false)

	// Several ranges are answered with the whole file.
	if _, body := c.expect(200, "GET", "/f", map[string]string{"Range": "bytes=0-1,3-4"}, ""); body != "0123456789" {
		t.Fatalf("several ranges: %q", body)
	}
	resp, _ := c.expect(200, "HEAD", "/f", nil, "")
	c.expect(304, "GET", "/f", map[string]string{"If-None-Match": resp.Header.Get("Etag")}, "")
	c.expect(416, "GET", "/f", map[string]string{"Range": "bytes=100-200"}, "")
	if _, body := c.expect(200, "GET", "/empty", nil, ""); body != "" {
		t.Fatalf("empty file: %q", body)
	}
	c.expect(500, "GET", "/noseek", nil, "")

	// A file shorter than it said ends the response short.
	if resp, err := c.c.Get(c.base + "/short"); err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	waitFor(t, "the read failure logged", func() bool { return logs.has(errDisk, "") })
	waitFor(t, "the files closed", func() bool { return closed.Load() == 2 })

	pool.refuse.Store(true)
	c.expect(503, "GET", "/f", nil, "")
	if !logs.has(errRefused, "") {
		t.Fatal("the refusal is not logged")
	}

	dir, err := NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	c = newClient(t, serve(t, &Handler{FileSystem: dir, Offload: newTestPool(t, 2).offload}, fibhttp.DefaultConfig()), false)
	c.expect(201, "PUT", "/f", nil, "on disk")
	if _, body := c.expect(200, "GET", "/f", nil, ""); body != "on disk" {
		t.Fatalf("GET of a Dir file: %q", body)
	}
	if _, body := c.expect(206, "GET", "/f", map[string]string{"Range": "bytes=3-"}, ""); body != "disk" {
		t.Fatalf("range of a Dir file: %q", body)
	}
}

// counter is a count that a test can wait on to stop growing.
type counter struct{ n atomic.Int64 }

// waitSteady waits until the count has not changed for a while, which is
// how a test sees that the Handler waits for a client that reads nothing.
func (c *counter) waitSteady(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	last := int64(-1)
	for time.Now().Before(deadline) {
		n := c.n.Load()
		if n == last && n > 0 {
			return
		}
		last = n
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("the response never waited for the client")
}

// stalledConn sends a raw HTTP/1.1 request on a connection with a small
// receive buffer, and reads nothing of the answer.
func stalledConn(t *testing.T, base, request string) net.Conn {
	t.Helper()
	d := net.Dialer{Timeout: testTimeout, Control: func(_, _ string, rc syscall.RawConn) error {
		var serr error
		if err := rc.Control(func(fd uintptr) { serr = setRecvBuffer(fd, 4<<10) }); err != nil {
			return err
		}
		return serr
	}}
	conn, err := d.Dial("tcp", strings.TrimPrefix(base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	return conn
}

// drain reads conn until it ends, which it must before the test's deadline.
func drain(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(testTimeout))
	_, err := io.Copy(io.Discard, conn)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("the response did not end")
	}
}

// waitClosed waits for done to be closed.
func waitClosed(t *testing.T, what string, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatalf("%s: not closed", what)
	}
}

// slowClientFS serves, beside a MemFS, /big, a file of 1 GiB of zeros, and
// /many, a collection of a million files, neither of which is ever read
// whole: they keep a response going until its client stops reading. It
// counts what is read of them, and tells when they are closed.
type slowClientFS struct {
	*hookFS
	read   counter
	closed chan struct{}
}

func newSlowClientFS() *slowClientFS {
	fs := &slowClientFS{closed: make(chan struct{})}
	var once sync.Once
	closer := func() error { once.Do(func() { close(fs.closed) }); return nil }
	fs.hookFS = &hookFS{FileSystem: NewMemFS(),
		stat: func(name string) (os.FileInfo, error) {
			switch name {
			case "/big":
				return fakeInfo{name: "big", size: 1 << 30}, nil
			case "/many":
				return fakeInfo{name: "many", mode: os.ModeDir | 0o755}, nil
			}
			return nil, errPass
		},
		open: func(name string, _ int) (File, error) {
			switch name {
			case "/big":
				return &hookFile{close: closer,
					seek: func(o int64, _ int) (int64, error) { return o, nil },
					read: func(p []byte) (int, error) {
						clear(p)
						fs.read.n.Add(int64(len(p)))
						return len(p), nil
					}}, nil
			case "/many":
				given := 0
				return &hookFile{close: closer, readdir: func(count int) ([]os.FileInfo, error) {
					if given >= 1_000_000 {
						return nil, io.EOF
					}
					infos := make([]os.FileInfo, count)
					for i := range infos {
						infos[i] = fakeInfo{name: fmt.Sprintf("m%07d", given), size: 1}
						given++
					}
					fs.read.n.Add(int64(count))
					return infos, nil
				}}, nil
			}
			return nil, errPass
		},
	}
	return fs
}

const propfindLength = `<D:propfind xmlns:D="DAV:"><D:prop><D:getcontentlength/></D:prop></D:propfind>`

func slowRequests(base string) map[string]string {
	host := strings.TrimPrefix(base, "http://")
	return map[string]string{
		"GET": "GET /big HTTP/1.1\r\nHost: " + host + "\r\nConnection: close\r\n\r\n",
		"PROPFIND": "PROPFIND /many HTTP/1.1\r\nHost: " + host + "\r\nDepth: 1\r\nConnection: close\r\nContent-Length: " +
			fmt.Sprint(len(propfindLength)) + "\r\n\r\n" + propfindLength,
	}
}

// TestSlowClientRefused checks a GET and a PROPFIND whose client fell
// behind and whose work Offload then refuses to go on with: the response
// ends there, the refusal is logged and the file closed.
func TestSlowClientRefused(t *testing.T) {
	for _, method := range []string{"GET", "PROPFIND"} {
		t.Run(method, func(t *testing.T) {
			fs := newSlowClientFS()
			var logs logRecorder
			// The request's first piece of work runs, and is the one the
			// response begins in; going on after the client is refused.
			h := &Handler{FileSystem: fs, Offload: limitedOffload(1), Logger: logs.log, MaxPropfindResponses: -1}
			base := serve(t, h, fibhttp.DefaultConfig())
			conn := stalledConn(t, base, slowRequests(base)[method])
			fs.read.waitSteady(t)
			drain(t, conn)
			waitClosed(t, "the file", fs.closed)
			if !logs.has(errRefused, "") {
				t.Fatal("the refusal is not logged")
			}
		})
	}
}

// TestSlowClientGone checks a GET and a PROPFIND whose client fell behind
// and then went: the file is closed.
func TestSlowClientGone(t *testing.T) {
	for _, method := range []string{"GET", "PROPFIND"} {
		t.Run(method, func(t *testing.T) {
			fs := newSlowClientFS()
			h := &Handler{FileSystem: fs, Offload: newTestPool(t, 2).offload, MaxPropfindResponses: -1}
			base := serve(t, h, fibhttp.DefaultConfig())
			conn := stalledConn(t, base, slowRequests(base)[method])
			fs.read.waitSteady(t)
			_ = conn.Close()
			waitClosed(t, "the file", fs.closed)
		})
	}
}

// TestPropfindMemberFailures checks a PROPFIND whose members fail as their
// dead properties are read: one gone since it was listed is left out, and
// one that cannot be read fails the request.
func TestPropfindMemberFailures(t *testing.T) {
	mem := NewMemFS()
	if err := mem.Mkdir(context.Background(), "/d", 0o755); err != nil {
		t.Fatal(err)
	}
	memPut(t, mem, "/d/a-gone", "x")
	memPut(t, mem, "/d/b-bad", "x")
	fs := &hookFS{FileSystem: mem, open: func(name string, _ int) (File, error) {
		switch name {
		case "/d/a-gone":
			return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrNotExist}
		case "/d/b-bad":
			return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrPermission}
		}
		return nil, errPass
	}}
	c := newClient(t, serve(t, &Handler{FileSystem: fs}, fibhttp.DefaultConfig()), false)
	c.expect(403, "PROPFIND", "/d", map[string]string{"Depth": "1"}, "")
}

// TestOffloadPutEdges checks a streamed PUT with Offload that passes
// MaxPutBytes, whose client goes, whose writing Offload refuses, and whose
// writes fail.
func TestOffloadPutEdges(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	newPut := func(t *testing.T, fs FileSystem, offload func(func(error)), max int64) (*client, *putRecorder) {
		var puts putRecorder
		h := &Handler{FileSystem: fs, Offload: offload, OnPut: puts.onPut, MaxPutBytes: max}
		return newClient(t, serve(t, h, config), false), &puts
	}
	// streaming sends a PUT whose body keeps coming until the test ends.
	streaming := func(t *testing.T, c *client, size int) <-chan result {
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
		go func() { _, _ = pw.Write([]byte(strings.Repeat("p", size))) }()
		return c.send("PUT", "/f", nil, pr)
	}
	answer := func(t *testing.T, what string, done <-chan result, status int) {
		t.Helper()
		select {
		case r := <-done:
			if r.err == nil && r.status != status {
				t.Fatalf("%s: %d %s, want %d", what, r.status, r.body, status)
			}
		case <-time.After(testTimeout):
			t.Fatalf("%s: no answer", what)
		}
	}

	t.Run("MaxPutBytes", func(t *testing.T) {
		c, puts := newPut(t, NewMemFS(), newTestPool(t, 2).offload, 64<<10)
		answer(t, "PUT past MaxPutBytes", streaming(t, c, 128<<10), 413)
		waitFor(t, "OnPut", func() bool { return puts.has(errPutGivenUp) })
	})

	t.Run("MaxPutBytesWhileWriting", func(t *testing.T) {
		// The body passes the limit while a write waits for the disk: the
		// write, once done, sees the upload given up and removes it.
		pool := newTestPool(t, 2)
		fs := &poolFS{FileSystem: NewMemFS(), pool: pool, gate: make(chan struct{}), writing: make(chan struct{})}
		c, puts := newPut(t, fs, pool.offload, 64<<10)
		openGate := sync.OnceFunc(func() { close(fs.gate) })
		t.Cleanup(openGate)
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
		done := c.send("PUT", "/f", nil, pr)
		go func() {
			if _, err := pw.Write([]byte(strings.Repeat("a", 1<<10))); err != nil {
				return
			}
			select {
			case <-fs.writing:
			case <-time.After(testTimeout):
				return
			}
			_, _ = pw.Write([]byte(strings.Repeat("b", 128<<10)))
		}()
		answer(t, "PUT past MaxPutBytes while writing", done, 413)
		openGate()
		waitFor(t, "OnPut", func() bool { return puts.has(errPutGivenUp) })
		waitFor(t, "the temporary file to go", func() bool { return len(tempMembers(t, fs.FileSystem, "/")) == 0 })
	})

	t.Run("MaxPutBytesRefused", func(t *testing.T) {
		// Removing the upload is refused: it is removed all the same.
		fs := NewMemFS()
		c, puts := newPut(t, fs, limitedOffload(1), 1)
		answer(t, "PUT past MaxPutBytes, refused", streaming(t, c, 4<<10), 413)
		waitFor(t, "OnPut", func() bool { return puts.has(errPutGivenUp) })
		waitFor(t, "the temporary file to go", func() bool { return len(tempMembers(t, fs, "/")) == 0 })
	})

	t.Run("ClientGone", func(t *testing.T) {
		fs := NewMemFS()
		c, puts := newPut(t, fs, newTestPool(t, 2).offload, 0)
		conn, err := net.DialTimeout("tcp", strings.TrimPrefix(c.base, "http://"), testTimeout)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := io.WriteString(conn, "PUT /f HTTP/1.1\r\nHost: x\r\nContent-Length: 1048576\r\n\r\n"+strings.Repeat("n", 4096)); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the temporary file", func() bool { return len(tempMembers(t, fs, "/")) == 1 })
		_ = conn.Close()
		waitFor(t, "OnPut", func() bool { return puts.has(errPutGivenUp) })
		waitFor(t, "the temporary file to go", func() bool { return len(tempMembers(t, fs, "/")) == 0 })
	})

	t.Run("Refused", func(t *testing.T) {
		fs := NewMemFS()
		// The PUT's first piece of work runs; writing its body is refused.
		c, puts := newPut(t, fs, limitedOffload(1), 0)
		answer(t, "PUT whose writing is refused", streaming(t, c, 4<<10), 503)
		waitFor(t, "OnPut", func() bool { return puts.has(errPutGivenUp) })
		waitFor(t, "the temporary file to go", func() bool { return len(tempMembers(t, fs, "/")) == 0 })
	})

	t.Run("WriteFails", func(t *testing.T) {
		mem := NewMemFS()
		fs := &hookFS{FileSystem: mem, open: func(name string, flag int) (File, error) {
			if !isTempMember(path.Base(name)) {
				return nil, errPass
			}
			f, err := mem.OpenFile(context.Background(), name, flag, 0o644)
			if err != nil {
				return nil, err
			}
			return &hookFile{File: f, write: func([]byte) (int, error) { return 0, errDisk }}, nil
		}}
		c, puts := newPut(t, fs, newTestPool(t, 2).offload, 0)
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
		done := c.send("PUT", "/f", nil, pr)
		go func() {
			for range 4 {
				if _, err := pw.Write([]byte(strings.Repeat("w", 1<<10))); err != nil {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			_ = pw.Close()
		}()
		answer(t, "PUT whose writes fail", done, 500)
		waitFor(t, "OnPut", func() bool { return puts.has(errDisk) })
	})
}

// TestNamespaceGrantCancelled checks that a change waiting for another's
// namespace hold, whose client goes meanwhile, is not made once the hold is
// free, and gives back what it was granted.
func TestNamespaceGrantCancelled(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	fs := newWatchFS()
	c := newClient(t, serve(t, &Handler{FileSystem: fs}, config), false)
	// Written past watchFS, whose first write streamedPut waits for.
	memPut(t, fs.FileSystem.(*MemFS), "/f", "old")
	pw, put := streamedPut(t, c, fs, "/f")

	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(c.base, "http://"), testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "DELETE /f HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	// The DELETE waits for the PUT; its client goes, and the request is
	// cancelled, before the PUT is done.
	time.Sleep(200 * time.Millisecond)
	_ = conn.Close()
	time.Sleep(300 * time.Millisecond)
	_ = pw.Close()
	if r := wait(t, "PUT", put); r.status != 204 {
		t.Fatalf("PUT: %d %s", r.status, r.body)
	}
	if _, body := c.expect(200, "GET", "/f", nil, ""); len(body) != 1<<10 {
		t.Fatalf("GET after the cancelled DELETE: %d bytes", len(body))
	}
	c.expect(204, "DELETE", "/f", nil, "")
}
