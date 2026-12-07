//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"bufio"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	stdhttp "net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// testOffload is set for the second run of the tests, in which every
// Handler serve makes does its FileSystem work through Offload.
var testOffload bool

func TestMain(m *testing.M) {
	code := m.Run()
	if code == 0 {
		testOffload = true
		code = m.Run()
	}
	os.Exit(code)
}

// testPool is a bounded pool for Handler.Offload: size goroutines run work,
// and a job waits for one, or is refused when refuse is set. It knows its
// goroutines, so a test can tell whether FileSystem work runs on one.
type testPool struct {
	sem     chan struct{}
	refuse  atomic.Bool
	ran     atomic.Int64
	workers sync.Map // goroutine id → true while it runs work
}

func newTestPool(t testing.TB, size int) *testPool {
	return &testPool{sem: make(chan struct{}, size)}
}

var errRefused = errors.New("test pool: refused")

func (p *testPool) offload(work func(error)) {
	if p.refuse.Load() {
		work(errRefused)
		return
	}
	go func() {
		p.sem <- struct{}{}
		id := goid()
		p.workers.Store(id, true)
		p.ran.Add(1)
		work(nil)
		p.workers.Delete(id)
		<-p.sem
	}()
}

// onWorker reports whether the calling goroutine is running the pool's work.
func (p *testPool) onWorker() bool {
	_, ok := p.workers.Load(goid())
	return ok
}

// goid is the calling goroutine's id, from its stack's first line.
func goid() uint64 {
	var buf [64]byte
	b := buf[:runtime.Stack(buf[:], false)]
	b = bytes.TrimPrefix(b, []byte("goroutine "))
	if i := bytes.IndexByte(b, ' '); i > 0 {
		b = b[:i]
	}
	id, _ := strconv.ParseUint(string(b), 10, 64)
	return id
}

// poolFS is a FileSystem that records each call made off its pool's
// goroutines, and can make writes wait.
type poolFS struct {
	FileSystem
	pool *testPool

	mu  sync.Mutex
	off []string

	gate     chan struct{} // writes wait on it while it is set
	gateOnce sync.Once
	writing  chan struct{} // closed at the first write that waits
}

func (f *poolFS) check(op, name string) {
	if !f.pool.onWorker() {
		f.mu.Lock()
		f.off = append(f.off, op+" "+name)
		f.mu.Unlock()
	}
}

func (f *poolFS) offPool() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.off...)
}

func (f *poolFS) Mkdir(ctx context.Context, name string, perm os.FileMode) error {
	f.check("Mkdir", name)
	return f.FileSystem.Mkdir(ctx, name, perm)
}

func (f *poolFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (File, error) {
	f.check("OpenFile", name)
	file, err := f.FileSystem.OpenFile(ctx, name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &poolFile{File: file, fs: f, name: name}, nil
}

func (f *poolFS) RemoveAll(ctx context.Context, name string) error {
	f.check("RemoveAll", name)
	return f.FileSystem.RemoveAll(ctx, name)
}

func (f *poolFS) Rename(ctx context.Context, oldName, newName string) error {
	f.check("Rename", oldName)
	return f.FileSystem.Rename(ctx, oldName, newName)
}

func (f *poolFS) Stat(ctx context.Context, name string) (os.FileInfo, error) {
	f.check("Stat", name)
	return f.FileSystem.Stat(ctx, name)
}

type poolFile struct {
	File
	fs   *poolFS
	name string
}

func (f *poolFile) Write(p []byte) (int, error) {
	f.fs.check("Write", f.name)
	if gate := f.fs.gate; gate != nil {
		f.fs.gateOnce.Do(func() { close(f.fs.writing) })
		<-gate
	}
	return f.File.Write(p)
}

func (f *poolFile) Read(p []byte) (int, error) {
	f.fs.check("Read", f.name)
	return f.File.Read(p)
}

func (f *poolFile) Readdir(count int) ([]os.FileInfo, error) {
	f.fs.check("Readdir", f.name)
	return f.File.Readdir(count)
}

// DeadProps and Patch pass MemFS's dead properties through.
func (f *poolFile) DeadProps() (map[xml.Name]Property, error) {
	f.fs.check("DeadProps", f.name)
	if h, ok := f.File.(DeadPropsHolder); ok {
		return h.DeadProps()
	}
	return nil, nil
}

func (f *poolFile) Patch(patches []Proppatch) error {
	f.fs.check("Patch", f.name)
	if h, ok := f.File.(DeadPropsHolder); ok {
		return h.Patch(patches)
	}
	return os.ErrPermission
}

func newPoolServer(t *testing.T, size int, config fibhttp.Config, h2 bool) (*client, *poolFS, *testPool, *Handler) {
	pool := newTestPool(t, size)
	fs := &poolFS{FileSystem: NewMemFS(), pool: pool}
	h := &Handler{FileSystem: fs, Offload: pool.offload, AllowPropfindInfinity: true}
	return newClient(t, serve(t, h, config), h2), fs, pool, h
}

// TestOffloadRunsAllWorkOnPool sends every method, a streamed PUT and
// requests that wait on each other's namespace holds among them, and checks
// that no FileSystem or File call ran off the pool.
func TestOffloadRunsAllWorkOnPool(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("h2=%v", h2), func(t *testing.T) {
			c, fs, pool, _ := newPoolServer(t, 2, config, h2)
			c.expect(200, "OPTIONS", "/", nil, "")
			c.expect(201, "MKCOL", "/d", nil, "")
			big := strings.Repeat("0123456789abcdef", 1<<16) // 1 MiB, streamed
			c.expect(201, "PUT", "/d/big", nil, big)
			c.expect(201, "PUT", "/d/small", nil, "x")
			if _, body := c.expect(200, "GET", "/d/big", nil, ""); body != big {
				t.Fatalf("GET /d/big: %d bytes, want %d", len(body), len(big))
			}
			_, body := c.expect(206, "GET", "/d/big", map[string]string{"Range": "bytes=16-31"}, "")
			if body != "0123456789abcdef" {
				t.Fatalf("ranged GET: %q", body)
			}
			c.expect(200, "HEAD", "/d/big", nil, "")
			c.expect(200, "GET", "/d/", nil, "")
			c.expect(207, "PROPFIND", "/", map[string]string{"Depth": "infinity"}, "")
			c.expect(207, "PROPPATCH", "/d/small", nil, propSet(`<x:a xmlns:x="urn:x">1</x:a>`))
			c.expect(201, "COPY", "/d", map[string]string{"Destination": c.base + "/e"}, "")
			c.expect(201, "MOVE", "/e", map[string]string{"Destination": c.base + "/f"}, "")
			resp, _ := c.expect(200, "LOCK", "/f/small", nil, exclusiveLock)
			token := resp.Header.Get("Lock-Token")
			c.expect(200, "LOCK", "/f/small", map[string]string{"If": "(" + token + ")"}, "")
			c.expect(204, "PUT", "/f/small", map[string]string{"If": "(" + token + ")"}, "y")
			c.expect(412, "PUT", "/f/small", map[string]string{"If": `(["nope"])`}, "z")
			c.expect(204, "UNLOCK", "/f/small", map[string]string{"Lock-Token": token}, "")
			// Changes of one name queue behind each other.
			var wg sync.WaitGroup
			for range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if resp, body := c.do("PUT", "/d/same", nil, strings.Repeat("v", 100<<10)); resp.StatusCode != 201 && resp.StatusCode != 204 {
						t.Errorf("PUT /d/same: %d %s", resp.StatusCode, body)
					}
				}()
			}
			wg.Wait()
			c.expect(204, "DELETE", "/f", nil, "")
			if off := fs.offPool(); len(off) > 0 {
				t.Fatalf("FileSystem calls off the pool: %q", off)
			}
			if pool.ran.Load() == 0 {
				t.Fatal("the pool ran nothing")
			}
		})
	}
}

// countingWriter counts what a client has handed its request body.
type countingWriter struct {
	n atomic.Int64
}

// TestOffloadPutBackpressure checks that a streamed PUT whose disk is slower
// than its client holds the body rather than gathering it: with every write
// waiting, the client gets only so far, and once the writes go on the whole
// body is stored.
func TestOffloadPutBackpressure(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	config.MaxStreamedBodyBytes = 1 << 30
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("h2=%v", h2), func(t *testing.T) {
			c, fs, _, _ := newPoolServer(t, 2, config, h2)
			fs.gate, fs.writing = make(chan struct{}), make(chan struct{})
			// Far past the socket buffers, the stream window and
			// putHoldAt, yet sent whole within the client's testTimeout
			// once the disk lets it on, under the race detector on a
			// loaded runner: 256 MiB was not (CI, ubuntu, h2).
			const total = 64 << 20
			var sent countingWriter
			pr, pw := io.Pipe()
			t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
			put := c.send("PUT", "/big", nil, pr)
			go func() {
				chunk := bytes.Repeat([]byte("z"), 64<<10)
				for sent.n.Load() < total {
					if _, err := pw.Write(chunk); err != nil {
						return
					}
					sent.n.Add(int64(len(chunk)))
				}
				_ = pw.Close()
			}()
			select {
			case <-fs.writing:
			case <-time.After(testTimeout):
				t.Fatal("PUT wrote nothing")
			}
			// The client is held back once the socket's and the server's
			// buffers and putHoldAt are full: far short of the body.
			var last int64 = -1
			deadline := time.Now().Add(testTimeout)
			for {
				time.Sleep(200 * time.Millisecond)
				n := sent.n.Load()
				if n == last {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the client kept sending while the disk waited: %d bytes", n)
				}
				last = n
			}
			if last >= total/2 {
				t.Fatalf("the client sent %d of %d bytes while the disk waited", last, total)
			}
			close(fs.gate)
			if r := wait(t, "PUT", put); r.status != 201 {
				t.Fatalf("PUT: %d %s", r.status, r.body)
			}
			info, err := fs.FileSystem.Stat(context.Background(), "/big")
			if err != nil || info.Size() != total {
				t.Fatalf("stored %v bytes (%v), want %d", info, err, total)
			}
		})
	}
}

// TestOffloadRefused checks the answers when Offload refuses work: 503 with
// Retry-After, and an upload refused in the middle leaves no temporary file
// and no target.
func TestOffloadRefused(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	c, fs, pool, _ := newPoolServer(t, 2, config, false)
	c.expect(201, "PUT", "/a", nil, "x")
	pool.refuse.Store(true)
	for _, m := range []string{"GET", "PROPFIND", "PUT", "DELETE", "LOCK"} {
		body := ""
		if m == "LOCK" {
			body = exclusiveLock
		}
		resp, _ := c.expect(503, m, "/a", nil, body)
		if resp.Header.Get("Retry-After") == "" {
			t.Fatalf("%s: 503 without Retry-After", m)
		}
	}
	pool.refuse.Store(false)

	fs.gate, fs.writing = make(chan struct{}), make(chan struct{})
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
	put := c.send("PUT", "/b", nil, pr)
	stop := make(chan struct{})
	go func() {
		chunk := bytes.Repeat([]byte("z"), 16<<10)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := pw.Write(chunk); err != nil {
				return
			}
		}
	}()
	<-fs.writing
	pool.refuse.Store(true)
	close(fs.gate)
	select {
	case r := <-put:
		if r.err == nil && r.status != 503 {
			t.Fatalf("PUT refused mid-body: %d %s", r.status, r.body)
		}
	case <-time.After(testTimeout):
		t.Fatal("PUT refused mid-body did not end")
	}
	close(stop)
	_ = pw.CloseWithError(io.ErrUnexpectedEOF)
	waitFor(t, "the temporary file to go", func() bool { return len(tempMembers(t, fs.FileSystem, "/")) == 0 })
	if _, err := fs.FileSystem.Stat(context.Background(), "/b"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused PUT left /b: %v", err)
	}
}

// stalledRequest sends a raw HTTP/1.1 request and reads nothing of the
// answer until the returned func is called, which reads all of it.
func stalledRequest(t *testing.T, base, request string) func() []byte {
	t.Helper()
	// The receive buffer is small, so that the server's output backs up
	// soon and often, and set before the connection is made, so that the
	// window TCP offers fits it. Shrunk on a connection already open, on
	// Linux, the rest of a large response then came only seconds apart,
	// past the test's deadline.
	d := net.Dialer{Control: func(_, _ string, rc syscall.RawConn) error {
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
	return func() []byte {
		_ = conn.SetReadDeadline(time.Now().Add(testTimeout))
		data, err := io.ReadAll(conn)
		if err != nil {
			t.Fatalf("reading the stalled response: %v after %d bytes; head %q", err, len(data), data[:min(len(data), 300)])
		}
		return data
	}
}

// TestOffloadSlowReaders checks that a PROPFIND and a GET whose clients stop
// reading hold no goroutine of the pool: with a pool of one, other requests
// are served meanwhile, and the stalled ones then finish whole.
func TestOffloadSlowReaders(t *testing.T) {
	c, fs, _, _ := newPoolServer(t, 1, fibhttp.DefaultConfig(), false)
	fill(t, fs.FileSystem, "/d", 20000)
	big := bytes.Repeat([]byte("0123456789"), 2<<20) // 20 MB
	f, err := fs.FileSystem.OpenFile(context.Background(), "/big", os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write(big)
	_ = f.Close()

	host := strings.TrimPrefix(c.base, "http://")
	propfind := stalledRequest(t, c.base, "PROPFIND /d HTTP/1.1\r\nHost: "+host+"\r\nDepth: 1\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
	get := stalledRequest(t, c.base, "GET /big HTTP/1.1\r\nHost: "+host+"\r\nConnection: close\r\n\r\n")
	time.Sleep(300 * time.Millisecond)
	for range 3 {
		c.expect(200, "GET", "/d/", nil, "")
		c.expect(207, "PROPFIND", "/", map[string]string{"Depth": "0"}, "")
	}

	resp, err := stdhttp.ReadResponse(bufio.NewReader(bytes.NewReader(get())), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil || !bytes.Equal(body, big) {
		t.Fatalf("stalled GET: %d bytes (%v), want %d", len(body), err, len(big))
	}
	resp, err = stdhttp.ReadResponse(bufio.NewReader(bytes.NewReader(propfind())), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err = io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if ms := parseMS(t, string(body)); len(ms.Responses) != 20001 {
		t.Fatalf("stalled PROPFIND: %d responses, want 20001", len(ms.Responses))
	}
	if off := fs.offPool(); len(off) > 0 {
		t.Fatalf("FileSystem calls off the pool: %q", off[:min(len(off), 5)])
	}
}

// TestMaxLocks checks that the MemLS a Handler makes holds at most MaxLocks
// locks, answering 503 past them.
func TestMaxLocks(t *testing.T) {
	h := &Handler{FileSystem: NewMemFS(), MaxLocks: 2}
	c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
	c.expect(201, "LOCK", "/a", nil, exclusiveLock)
	resp, _ := c.expect(201, "LOCK", "/b", nil, exclusiveLock)
	c.expect(503, "LOCK", "/c", nil, exclusiveLock)
	c.expect(204, "UNLOCK", "/b", map[string]string{"Lock-Token": resp.Header.Get("Lock-Token")}, "")
	c.expect(201, "LOCK", "/c", nil, exclusiveLock)
	if (&Handler{}).locks().(*MemLS).MaxLocks != DefaultMaxLocks {
		t.Fatal("a Handler's MemLS is not bounded by DefaultMaxLocks")
	}
	if (&Handler{MaxLocks: -1}).locks().(*MemLS).MaxLocks != 0 {
		t.Fatal("MaxLocks < 0 bounds the MemLS")
	}
}

// TestMaxLocksPerPrincipal checks that the MemLS a Handler makes bounds the
// locks of each principal, answering 503 past them while other principals
// still lock, and the defaults: DefaultMaxLocksPerPrincipal with a
// Principal, no bound without one or when negative.
func TestMaxLocksPerPrincipal(t *testing.T) {
	h := &Handler{FileSystem: NewMemFS(), MaxLocksPerPrincipal: 1,
		Principal: func(c *fibhttp.Context) string { return c.Request.Header.Get("X-User") }}
	c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
	a := map[string]string{"X-User": "a"}
	resp, _ := c.expect(201, "LOCK", "/a", a, exclusiveLock)
	c.expect(503, "LOCK", "/z", a, exclusiveLock)
	c.expect(201, "LOCK", "/b", map[string]string{"X-User": "b"}, exclusiveLock)
	c.expect(204, "UNLOCK", "/a", map[string]string{"X-User": "a", "Lock-Token": resp.Header.Get("Lock-Token")}, "")
	c.expect(201, "LOCK", "/c", a, exclusiveLock)

	principal := func(*fibhttp.Context) string { return "" }
	if n := (&Handler{Principal: principal}).locks().(*MemLS).MaxLocksPerPrincipal; n != DefaultMaxLocksPerPrincipal {
		t.Fatalf("with a Principal: %d", n)
	}
	if n := (&Handler{}).locks().(*MemLS).MaxLocksPerPrincipal; n != 0 {
		t.Fatalf("without a Principal: %d", n)
	}
	if n := (&Handler{Principal: principal, MaxLocksPerPrincipal: -1}).locks().(*MemLS).MaxLocksPerPrincipal; n != 0 {
		t.Fatalf("MaxLocksPerPrincipal < 0: %d", n)
	}
}
