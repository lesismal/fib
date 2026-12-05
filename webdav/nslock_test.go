//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	stdhttp "net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// watchFS is a FileSystem that tells of the first write to any file, and
// records a Rename or RemoveAll of a name that a file opened for writing
// still holds open, which the namespace lock rules out.
type watchFS struct {
	FileSystem
	wrote     chan struct{}
	wroteOnce sync.Once

	mu       sync.Mutex
	writing  map[string]int
	overlaps []string
}

func newWatchFS() *watchFS {
	return &watchFS{FileSystem: NewMemFS(), wrote: make(chan struct{}), writing: map[string]int{}}
}

type watchFile struct {
	File
	fs   *watchFS
	name string
	once sync.Once
}

func (w *watchFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (File, error) {
	f, err := w.FileSystem.OpenFile(ctx, name, flag, perm)
	if err != nil || flag&(os.O_WRONLY|os.O_RDWR) == 0 {
		return f, err
	}
	w.mu.Lock()
	w.writing[name]++
	w.mu.Unlock()
	return &watchFile{File: f, fs: w, name: name}, nil
}

func (f *watchFile) Write(p []byte) (int, error) {
	f.fs.wroteOnce.Do(func() { close(f.fs.wrote) })
	return f.File.Write(p)
}

func (f *watchFile) Close() error {
	f.once.Do(func() {
		f.fs.mu.Lock()
		f.fs.writing[f.name]--
		f.fs.mu.Unlock()
	})
	return f.File.Close()
}

func (w *watchFS) busy(op string, names ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, name := range names {
		for open, n := range w.writing {
			if n > 0 && (open == name || isBelow(open, name)) {
				w.overlaps = append(w.overlaps, op+" "+name+" while "+open+" is being written")
			}
		}
	}
}

func (w *watchFS) Rename(ctx context.Context, oldName, newName string) error {
	w.busy("Rename", oldName, newName)
	return w.FileSystem.Rename(ctx, oldName, newName)
}

func (w *watchFS) RemoveAll(ctx context.Context, name string) error {
	w.busy("RemoveAll", name)
	return w.FileSystem.RemoveAll(ctx, name)
}

// result is a response a request sent in the background got.
type result struct {
	status int
	body   string
	err    error
}

// send sends a request in the background; its result arrives on the channel.
func (c *client) send(method, target string, header map[string]string, body io.Reader) <-chan result {
	done := make(chan result, 1)
	req, err := stdhttp.NewRequest(method, c.base+target, body)
	if err != nil {
		c.t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	go func() {
		resp, err := c.c.Do(req)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		done <- result{status: resp.StatusCode, body: string(data), err: err}
	}()
	return done
}

func wait(t *testing.T, what string, done <-chan result) result {
	t.Helper()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("%s: %v", what, r.err)
		}
		return r
	case <-time.After(testTimeout):
		t.Fatalf("%s: no response in %v", what, testTimeout)
	}
	return result{}
}

// pending checks that done has no response yet, a while after the request
// was sent.
func pending(t *testing.T, what string, done <-chan result) {
	t.Helper()
	select {
	case r := <-done:
		t.Fatalf("%s answered %d (%v) while it should wait", what, r.status, r.err)
	case <-time.After(300 * time.Millisecond):
	}
}

const exclusiveLock = `<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`

// streamedPut starts a PUT whose body streams through a pipe, and waits for
// the Handler to have written its first piece.
func streamedPut(t *testing.T, c *client, fs *watchFS, target string) (*io.PipeWriter, <-chan result) {
	t.Helper()
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
	done := c.send("PUT", target, nil, pr)
	go func() { _, _ = pw.Write([]byte(strings.Repeat("a", 1<<10))) }()
	select {
	case <-fs.wrote:
	case r := <-done:
		t.Fatalf("PUT answered %d (%v) before its body ended", r.status, r.err)
	case <-time.After(testTimeout):
		t.Fatal("PUT wrote nothing")
	}
	return pw, done
}

// TestLockWaitsForStreamedPut checks that a LOCK of a collection a streamed
// PUT is writing into is not granted until the PUT is done, so that the PUT,
// which confirmed there was no lock, does not finish its write under one,
// while reads go on meanwhile.
func TestLockWaitsForStreamedPut(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("h2=%v", h2), func(t *testing.T) {
			fs := newWatchFS()
			c := newClient(t, serve(t, &Handler{FileSystem: fs}, config), h2)
			c.expect(201, "MKCOL", "/d", nil, "")

			pw, put := streamedPut(t, c, fs, "/d/f")
			lock := c.send("LOCK", "/d", nil, strings.NewReader(exclusiveLock))
			pending(t, "LOCK during the PUT", lock)
			// Reads do not wait for the write.
			c.expect(207, "PROPFIND", "/d", map[string]string{"Depth": "1"}, "")
			c.expect(200, "GET", "/d", nil, "")
			// Nor does a change elsewhere.
			c.expect(201, "PUT", "/elsewhere", nil, "x")

			if _, err := pw.Write([]byte("tail")); err != nil {
				t.Fatal(err)
			}
			_ = pw.Close()
			if r := wait(t, "PUT", put); r.status != 201 {
				t.Fatalf("PUT: %d %s", r.status, r.body)
			}
			if r := wait(t, "LOCK", lock); r.status != 200 {
				t.Fatalf("LOCK: %d %s", r.status, r.body)
			}
			if _, body := c.expect(200, "GET", "/d/f", nil, ""); len(body) != 1<<10+4 {
				t.Fatalf("PUT stored %d bytes", len(body))
			}
			// The lock is now held: the next PUT needs its token.
			c.expect(423, "PUT", "/d/f", nil, "x")
		})
	}
}

// TestPutMoveSerialize checks that a MOVE of a resource a streamed PUT is
// writing waits for the PUT, and that PUTs and MOVEs racing on one name
// never rename what is still being written.
func TestPutMoveSerialize(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	fs := newWatchFS()
	c := newClient(t, serve(t, &Handler{FileSystem: fs}, config), false)

	pw, put := streamedPut(t, c, fs, "/f")
	move := c.send("MOVE", "/f", map[string]string{"Destination": "/g"}, nil)
	pending(t, "MOVE during the PUT", move)
	_, _ = pw.Write([]byte("tail"))
	_ = pw.Close()
	if r := wait(t, "PUT", put); r.status != 201 {
		t.Fatalf("PUT: %d %s", r.status, r.body)
	}
	if r := wait(t, "MOVE", move); r.status != 201 {
		t.Fatalf("MOVE: %d %s", r.status, r.body)
	}
	if _, body := c.expect(200, "GET", "/g", nil, ""); len(body) != 1<<10+4 {
		t.Fatalf("MOVE took %d bytes", len(body))
	}
	c.expect(404, "GET", "/f", nil, "")

	// PUTs and MOVEs on one name, in parallel.
	var wg sync.WaitGroup
	var failed atomic.Value
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 5 {
				var r <-chan result
				if (i+j)%2 == 0 {
					r = c.send("PUT", "/x", nil, strings.NewReader(strings.Repeat("y", 4<<10)))
				} else {
					r = c.send("MOVE", "/x", map[string]string{"Destination": "/z"}, nil)
				}
				select {
				case res := <-r:
					if res.err != nil || res.status >= 500 {
						failed.Store(fmt.Sprintf("%d %v %s", res.status, res.err, res.body))
					}
				case <-time.After(testTimeout):
					failed.Store("no response")
				}
			}
		}()
	}
	wg.Wait()
	if f := failed.Load(); f != nil {
		t.Fatal(f)
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if len(fs.overlaps) > 0 {
		t.Fatalf("changes overlapped a write: %v", fs.overlaps)
	}
}

func TestNamespaceLock(t *testing.T) {
	var ns nsLock
	ex := func(name string, deep bool) []nsHold { return []nsHold{{name: name, deep: deep, exclusive: true}} }
	sh := func(name string, deep bool) []nsHold { return []nsHold{{name: name, deep: deep}} }
	try := func(holds []nsHold) bool {
		return ns.lock(holds, func() func() { return func() {} })
	}
	dropWaiters := func() { ns.waiters = nil }

	for _, tc := range []struct {
		held, want []nsHold
		ok         bool
	}{
		{ex("/a", false), ex("/a", false), false},
		{ex("/a", false), sh("/a", false), false},
		{sh("/a", false), sh("/a", true), true},
		{sh("/a", false), ex("/a", false), false},
		{ex("/a", false), ex("/a/b", false), true},
		{ex("/a", true), sh("/a/b/c", false), false},
		{sh("/a", true), sh("/a/b/c", false), true},
		{sh("/a", true), ex("/a/b/c", false), false},
		{ex("/a/b/c", false), ex("/a", false), true},
		{ex("/a/b/c", false), sh("/a", true), false},
		{sh("/a/b/c", false), sh("/a", true), true},
		{sh("/a/b/c", false), ex("/a", true), false},
		{ex("/a", true), ex("/ab", true), true},
		{ex("/", true), sh("/x", false), false},
		{sh("/x", false), ex("/", true), false},
		{sh("/x", false), ex("/", false), true},
	} {
		if !try(tc.held) {
			t.Fatalf("%v: not granted on an empty table", tc.held)
		}
		if got := try(tc.want); got != tc.ok {
			t.Errorf("%v held, %v: granted %v, want %v", tc.held, tc.want, got, tc.ok)
		}
		if tc.ok {
			ns.unlock(tc.want)
		}
		dropWaiters()
		ns.unlock(tc.held)
		if len(ns.nodes) != 0 {
			t.Fatalf("%v: table not empty once given back: %v", tc.held, ns.nodes)
		}
	}

	// Waiters go in order, and a shared hold arriving after an exclusive
	// one waiting queues behind it rather than starving it.
	granted := make(chan string, 4)
	queue := func(name string) func() func() {
		return func() func() { return func() { granted <- name } }
	}
	next := func() string {
		select {
		case name := <-granted:
			return name
		case <-time.After(testTimeout):
			t.Fatal("no waiter granted")
		}
		return ""
	}
	if !ns.lock(sh("/a", false), nil) {
		t.Fatal("first shared hold waits")
	}
	if ns.lock(ex("/a", true), queue("writer")) {
		t.Fatal("exclusive hold granted beside a shared one")
	}
	if ns.lock(sh("/a", false), queue("reader")) {
		t.Fatal("shared hold jumped the waiting exclusive one")
	}
	if !ns.lock(ex("/b", false), nil) {
		t.Fatal("an unrelated hold waits")
	}
	ns.unlock(ex("/b", false))
	ns.unlock(sh("/a", false))
	if got := next(); got != "writer" {
		t.Fatalf("granted %s first", got)
	}
	select {
	case got := <-granted:
		t.Fatalf("%s granted beside the writer", got)
	case <-time.After(50 * time.Millisecond):
	}
	ns.unlock(ex("/a", true))
	if got := next(); got != "reader" {
		t.Fatalf("granted %s", got)
	}
	ns.unlock(sh("/a", false))
	if len(ns.nodes) != 0 || len(ns.waiters) != 0 {
		t.Fatalf("table not empty: %v %v", ns.nodes, ns.waiters)
	}
}

// refLookup is MemLS.Lookup by scanning every lock.
func refLookup(locks map[string]Lock, now time.Time, name string, deep bool) []string {
	var found []string
	for _, l := range locks {
		if !l.Expires.IsZero() && !now.Before(l.Expires) {
			continue
		}
		if l.covers(name) || deep && isBelow(l.Root, name) {
			found = append(found, l.Token)
		}
	}
	sort.Strings(found)
	return found
}

func tokens(locks []Lock) []string {
	found := make([]string, 0, len(locks))
	for _, l := range locks {
		found = append(found, l.Token)
	}
	sort.Strings(found)
	return found
}

// TestMemLSMany checks MemLS against a scan of every lock, with many shared
// locks at many depths, refreshed, unlocked and expiring in turn.
func TestMemLSMany(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	names := []string{"/"}
	for i := range 6 {
		a := fmt.Sprintf("/d%d", i)
		names = append(names, a, a+"x")
		for j := range 4 {
			b := fmt.Sprintf("%s/e%d", a, j)
			names = append(names, b)
			for k := range 3 {
				names = append(names, fmt.Sprintf("%s/f%d", b, k))
			}
		}
	}
	ls := NewMemLS()
	ref := map[string]Lock{}
	now := time.Unix(1000, 0)
	for i := range 2000 {
		root := names[rng.Intn(len(names))]
		d := time.Duration(1+rng.Intn(300)) * time.Second
		if rng.Intn(10) == 0 {
			d = -1
		}
		details := LockDetails{Root: root, Duration: d, Shared: true, ZeroDepth: rng.Intn(2) == 0}
		token, err := ls.Create(now, details)
		if err != nil {
			t.Fatal(err)
		}
		ref[token] = Lock{Token: token, LockDetails: details, Expires: expiry(now, d)}
		if i%7 == 0 {
			// An exclusive lock where shared ones are must be refused.
			if _, err := ls.Create(now, LockDetails{Root: root, Duration: time.Second}); err != ErrLocked {
				t.Fatalf("exclusive lock over shared ones at %s: %v", root, err)
			}
		}
		now = now.Add(100 * time.Millisecond)
	}
	check := func(when string) {
		t.Helper()
		for _, name := range append(names, "/d0/e0/f0/g", "/nope", "/d1x/y") {
			for _, deep := range []bool{false, true} {
				got, want := tokens(ls.Lookup(now, name, deep)), refLookup(ref, now, name, deep)
				if strings.Join(got, ",") != strings.Join(want, ",") {
					t.Fatalf("%s: Lookup(%s, deep %v): %d locks, want %d", when, name, deep, len(got), len(want))
				}
			}
		}
	}
	check("created")

	// Refresh some, to infinite, to longer and to shorter; unlock others.
	i := 0
	for token, l := range ref {
		switch i % 5 {
		case 0:
			l.Duration = -1
		case 1:
			l.Duration = 1000 * time.Second
		case 2:
			l.Duration = time.Second
		case 3:
			if err := ls.Unlock(now, token); err != nil && !l.Expires.IsZero() && now.Before(l.Expires) {
				t.Fatal(err)
			}
			delete(ref, token)
			i++
			continue
		default:
			i++
			continue
		}
		i++
		if !l.Expires.IsZero() && !now.Before(l.Expires) {
			if _, err := ls.Refresh(now, token, l.Duration); err != ErrNoSuchLock {
				t.Fatalf("Refresh of an expired lock: %v", err)
			}
			delete(ref, token)
			continue
		}
		got, err := ls.Refresh(now, token, l.Duration)
		if err != nil {
			t.Fatal(err)
		}
		l.Expires = expiry(now, l.Duration)
		if !got.Expires.Equal(l.Expires) {
			t.Fatalf("Refresh expires %v, want %v", got.Expires, l.Expires)
		}
		ref[token] = l
	}
	check("refreshed")

	// Expiry, in steps, in order.
	for step := 0; step < 12; step++ {
		now = now.Add(100 * time.Second)
		check(fmt.Sprintf("after %d steps", step))
	}
	for token := range ref {
		_, err := ls.Get(now, token)
		live := ref[token].Expires.IsZero()
		if live != (err == nil) {
			t.Fatalf("Get %s: %v, live %v", token, err, live)
		}
	}
	// Once every lock is gone, so is the index.
	for token := range ref {
		_ = ls.Unlock(now, token)
	}
	if ls.root.count != 0 || len(ls.root.children) != 0 || len(ls.expiry) != 0 || len(ls.byToken) != 0 {
		t.Fatalf("MemLS not empty: count %d children %d expiry %d tokens %d",
			ls.root.count, len(ls.root.children), len(ls.expiry), len(ls.byToken))
	}
}

// TestPrincipal checks that a lock token counts only for the principal that
// took the lock, when the Handler names principals.
func TestPrincipal(t *testing.T) {
	h := &Handler{FileSystem: NewMemFS(), Principal: func(c *fibhttp.Context) string { return c.Request.Header.Get("X-User") }}
	c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
	ann := func(m map[string]string) map[string]string { m["X-User"] = "ann"; return m }
	bob := func(m map[string]string) map[string]string { m["X-User"] = "bob"; return m }

	c.expect(201, "MKCOL", "/d", nil, "")
	resp, _ := c.expect(200, "LOCK", "/d", ann(map[string]string{}), exclusiveLock)
	token := resp.Header.Get("Lock-Token")
	withToken := func() map[string]string { return map[string]string{"If": "(" + token + ")"} }

	// Bob's request names the token, but it is not his to submit.
	c.expect(423, "PUT", "/d/f", bob(withToken()), "x")
	c.expect(423, "PUT", "/d/f", withToken(), "x")
	c.expect(403, "UNLOCK", "/d", bob(map[string]string{"Lock-Token": token}), "")
	c.expect(403, "LOCK", "/d", bob(withToken()), "")
	// The If header itself still holds for him: the token names a lock on
	// the resource, so a request that changes nothing is not refused.
	propfind := bob(withToken())
	propfind["Depth"] = "0"
	c.expect(207, "PROPFIND", "/d", propfind, "")

	c.expect(201, "PUT", "/d/f", ann(withToken()), "x")
	c.expect(200, "LOCK", "/d", ann(withToken()), "")
	c.expect(204, "UNLOCK", "/d", ann(map[string]string{"Lock-Token": token}), "")
	c.expect(204, "PUT", "/d/f", bob(map[string]string{}), "y")
}

// TestAbortedPutReleases checks that a streamed PUT whose client gives up
// mid-body gives its namespace holds back, so a LOCK waiting on it goes on.
func TestAbortedPutReleases(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("h2=%v", h2), func(t *testing.T) {
			fs := newWatchFS()
			c := newClient(t, serve(t, &Handler{FileSystem: fs}, config), h2)
			pw, put := streamedPut(t, c, fs, "/f")
			lock := c.send("LOCK", "/f", nil, strings.NewReader(exclusiveLock))
			pending(t, "LOCK during the PUT", lock)
			_ = pw.CloseWithError(io.ErrUnexpectedEOF)
			select {
			case <-put:
			case <-time.After(testTimeout):
				t.Fatal("aborted PUT did not end")
			}
			if r := wait(t, "LOCK", lock); r.status != 200 && r.status != 201 {
				t.Fatalf("LOCK: %d %s", r.status, r.body)
			}
		})
	}
}
