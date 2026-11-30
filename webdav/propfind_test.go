//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	fibhttp "github.com/lesismal/fib/http"
)

// fill creates count files in the collection dir of fs, made first, with
// names long enough that the Multi-Status listing them outgrows
// streamFlushAt many times over.
func fill(t testing.TB, fs FileSystem, dir string, count int) {
	t.Helper()
	ctx := context.Background()
	if dir != "/" {
		if err := fs.Mkdir(ctx, dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for i := range count {
		name := fmt.Sprintf("%s/file-%05d-%s.txt", strings.TrimSuffix(dir, "/"), i, strings.Repeat("x", 40))
		f, err := fs.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.Write([]byte("data"))
		_ = f.Close()
	}
}

// forProtocolsWith runs test over HTTP/1.1 and HTTP/2, each with a Handler
// of its own from newHandler.
func forProtocolsWith(t *testing.T, newHandler func(t *testing.T) *Handler, test func(t *testing.T, c *client)) {
	for _, h2 := range []bool{false, true} {
		name := "HTTP1"
		if h2 {
			name = "HTTP2"
		}
		t.Run(name, func(t *testing.T) {
			test(t, newClient(t, serve(t, newHandler(t), fibhttp.DefaultConfig()), h2))
		})
	}
}

// checkUnique fails the test when an href is listed twice.
func checkUnique(t testing.TB, ms msXML) {
	t.Helper()
	seen := map[string]bool{}
	for _, r := range ms.Responses {
		if seen[r.Href] {
			t.Fatalf("%s listed twice", r.Href)
		}
		seen[r.Href] = true
	}
}

func TestPropfindInfinityAllowed(t *testing.T) {
	forProtocolsWith(t, func(*testing.T) *Handler {
		return &Handler{FileSystem: NewMemFS(), AllowPropfindInfinity: true}
	}, func(t *testing.T, c *client) {
		c.expect(201, "MKCOL", "/d", nil, "")
		c.expect(201, "MKCOL", "/d/e", nil, "")
		c.expect(201, "PUT", "/d/f.html", nil, "<p>hi</p>")
		c.expect(201, "PUT", "/d/e/g", nil, "g")
		for _, header := range []map[string]string{{"Depth": "infinity"}, nil} {
			_, body := c.expect(207, "PROPFIND", "/d", header, "")
			want := "/d/ /d/e/ /d/e/g /d/f.html"
			if got := parseMS(t, body).hrefs(); strings.Join(got, " ") != want {
				t.Fatalf("Depth %v: hrefs %v, want %s", header, got, want)
			}
		}
	})
}

// A tree whose listing is many times streamFlushAt streams: no
// Content-Length, every member listed once, the body well formed.
func TestPropfindStreamsLargeTree(t *testing.T) {
	const dirs, perDir = 4, 700 // perDir is past readdirBatch
	forProtocolsWith(t, func(t *testing.T) *Handler {
		fs := NewMemFS()
		for i := range dirs {
			fill(t, fs, fmt.Sprintf("/d%d", i), perDir)
		}
		return &Handler{FileSystem: fs, AllowPropfindInfinity: true}
	}, func(t *testing.T, c *client) {
		resp, body := c.expect(207, "PROPFIND", "/", nil, "")
		if resp.ContentLength >= 0 {
			t.Fatalf("a %d-byte listing was not streamed: Content-Length %d", len(body), resp.ContentLength)
		}
		if len(body) < 8*streamFlushAt {
			t.Fatalf("listing of %d bytes is too small to test streaming", len(body))
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "xml") {
			t.Fatalf("Content-Type %q", ct)
		}
		ms := parseMS(t, body)
		if want := 1 + dirs + dirs*perDir; len(ms.Responses) != want {
			t.Fatalf("%d responses, want %d", len(ms.Responses), want)
		}
		checkUnique(t, ms)
		for _, r := range ms.Responses {
			if len(r.Propstats) == 0 || !strings.Contains(r.Propstats[0].Status, "200") {
				t.Fatalf("response %s: %+v", r.Href, r)
			}
		}

		// Depth 1 of a collection past readdirBatch, with a body.
		_, body = c.expect(207, "PROPFIND", "/d1", map[string]string{"Depth": "1"},
			`<D:propfind xmlns:D="DAV:"><D:prop><D:getcontentlength/></D:prop></D:propfind>`)
		ms = parseMS(t, body)
		if len(ms.Responses) != 1+perDir {
			t.Fatalf("Depth 1: %d responses, want %d", len(ms.Responses), 1+perDir)
		}
		checkUnique(t, ms)
		// MemFS lists by name.
		for i, r := range ms.Responses[1:] {
			if want := fmt.Sprintf("/d1/file-%05d-", i); !strings.HasPrefix(r.Href, want) {
				t.Fatalf("response %d is %s, want %s...", i+1, r.Href, want)
			}
		}
	})
}

// Dir reads a large directory in batches too.
func TestPropfindDirBatches(t *testing.T) {
	dir, err := NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	const count = 3*readdirBatch + 7
	fill(t, dir, "/big", count)
	c := newClient(t, serve(t, &Handler{FileSystem: dir}, fibhttp.DefaultConfig()), false)
	_, body := c.expect(207, "PROPFIND", "/big", map[string]string{"Depth": "1"}, "")
	ms := parseMS(t, body)
	if len(ms.Responses) != 1+count {
		t.Fatalf("%d responses, want %d", len(ms.Responses), 1+count)
	}
	checkUnique(t, ms)
}

// truncated checks that ms ends with a 507 for href, after want responses.
func truncated(t testing.TB, body string, href string, want int) {
	t.Helper()
	ms := parseMS(t, body)
	if len(ms.Responses) != want+1 {
		t.Fatalf("%d responses, want %d and the 507", len(ms.Responses), want)
	}
	last := ms.Responses[want]
	if last.Href != href || !strings.Contains(last.Status, "507") || !strings.Contains(body, "number-of-matches-within-limits") {
		t.Fatalf("last response %+v of %q", last, body[max(0, len(body)-400):])
	}
	checkUnique(t, msXML{Responses: ms.Responses[:want]})
}

func TestPropfindResponseLimit(t *testing.T) {
	forProtocolsWith(t, func(t *testing.T) *Handler {
		fs := NewMemFS()
		fill(t, fs, "/small", 30)
		fill(t, fs, "/big", 2000)
		return &Handler{FileSystem: fs, MaxPropfindResponses: 1500}
	}, func(t *testing.T, c *client) {
		depth1 := map[string]string{"Depth": "1"}
		// Within the limit.
		_, body := c.expect(207, "PROPFIND", "/small", depth1, "")
		if n := len(parseMS(t, body).Responses); n != 31 {
			t.Fatalf("%d responses", n)
		}
		// Past it, after the listing has begun to stream.
		resp, body := c.expect(207, "PROPFIND", "/big", depth1, "")
		if resp.ContentLength >= 0 {
			t.Fatalf("Content-Length %d", resp.ContentLength)
		}
		truncated(t, body, "/big/", 1500)
	})

	// Past it before anything was sent: the same 207, sent whole.
	c := newClient(t, serve(t, func() *Handler {
		fs := NewMemFS()
		fill(t, fs, "/d", 30)
		return &Handler{FileSystem: fs, MaxPropfindResponses: 10}
	}(), fibhttp.DefaultConfig()), false)
	_, body := c.expect(207, "PROPFIND", "/d", map[string]string{"Depth": "1"}, "")
	truncated(t, body, "/d/", 10)

	// Exactly at it, and no limit.
	for _, limit := range []int{31, -1} {
		fs := NewMemFS()
		fill(t, fs, "/d", 30)
		c := newClient(t, serve(t, &Handler{FileSystem: fs, MaxPropfindResponses: limit}, fibhttp.DefaultConfig()), false)
		_, body := c.expect(207, "PROPFIND", "/d", map[string]string{"Depth": "1"}, "")
		// A 507 is a response's status; the body's dates may hold "507".
		ms := parseMS(t, body)
		cut := false
		for _, r := range ms.Responses {
			cut = cut || strings.Contains(r.Status, "507")
		}
		if cut || strings.Contains(body, "number-of-matches-within-limits") || len(ms.Responses) != 31 {
			t.Fatalf("limit %d: %s", limit, body)
		}
	}
}

// failFS is a MemFS whose collection bad cannot be listed.
type failFS struct {
	*MemFS
	bad string
}

var errListing = errors.New("listing failed")

func (fs *failFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (File, error) {
	f, err := fs.MemFS.OpenFile(ctx, name, flag, perm)
	if err != nil || name != fs.bad {
		return f, err
	}
	return failFile{f}, nil
}

type failFile struct{ File }

func (failFile) Readdir(int) ([]os.FileInfo, error) { return nil, errListing }

func TestPropfindErrors(t *testing.T) {
	var logged atomic.Int32
	newHandler := func(t *testing.T) *Handler {
		fs := &failFS{MemFS: NewMemFS()}
		fill(t, fs.MemFS, "/a", 3)
		fill(t, fs.MemFS, "/b", 1000)
		if err := fs.Mkdir(context.Background(), "/b/z", 0o755); err != nil {
			t.Fatal(err)
		}
		fill(t, fs.MemFS, "/a/z", 1)
		return &Handler{FileSystem: fs, AllowPropfindInfinity: true,
			Logger: func(_ *fibhttp.Context, err error) {
				if errors.Is(err, errListing) {
					logged.Add(1)
				}
			}}
	}
	forProtocolsWith(t, func(t *testing.T) *Handler {
		h := newHandler(t)
		h.FileSystem.(*failFS).bad = "/a/z"
		return h
	}, func(t *testing.T, c *client) {
		// Before anything is sent the request fails whole.
		c.expect(500, "PROPFIND", "/a", nil, "")
	})
	forProtocolsWith(t, func(t *testing.T) *Handler {
		h := newHandler(t)
		h.FileSystem.(*failFS).bad = "/b/z"
		return h
	}, func(t *testing.T, c *client) {
		// Once the listing streams it ends, well formed, at the collection
		// that failed.
		resp, body := c.expect(207, "PROPFIND", "/b", nil, "")
		if resp.ContentLength >= 0 {
			t.Fatalf("Content-Length %d", resp.ContentLength)
		}
		ms := parseMS(t, body)
		last := ms.Responses[len(ms.Responses)-1]
		if last.Href != "/b/z/" || !strings.Contains(last.Status, "500") || !strings.Contains(body, "PROPFIND stopped here") {
			t.Fatalf("last response %+v", last)
		}
		if len(ms.Responses) != 1+1000+2 {
			t.Fatalf("%d responses", len(ms.Responses))
		}
	})
	if n := logged.Load(); n != 4 {
		t.Fatalf("Logger told of %d listing failures, want 4", n)
	}
}

// countFS counts the resources a MemFS opens.
type countFS struct {
	*MemFS
	mu     sync.Mutex
	opened []string
}

func (fs *countFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (File, error) {
	fs.mu.Lock()
	fs.opened = append(fs.opened, name)
	fs.mu.Unlock()
	return fs.MemFS.OpenFile(ctx, name, flag, perm)
}

func (fs *countFS) take() []string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	o := fs.opened
	fs.opened = nil
	return o
}

// A PROPFIND that asks only for live properties opens no member for its dead
// ones.
func TestPropfindOpensForDeadPropsOnly(t *testing.T) {
	fs := &countFS{MemFS: NewMemFS()}
	fill(t, fs.MemFS, "/d", 20)
	c := newClient(t, serve(t, &Handler{FileSystem: fs}, fibhttp.DefaultConfig()), false)
	depth1 := map[string]string{"Depth": "1"}
	fs.take()
	c.expect(207, "PROPFIND", "/d", depth1, `<D:propfind xmlns:D="DAV:"><D:prop><D:getetag/><D:resourcetype/></D:prop></D:propfind>`)
	if o := fs.take(); len(o) != 1 || o[0] != "/d" {
		t.Fatalf("live properties alone opened %v", o)
	}
	c.expect(207, "PROPFIND", "/d", depth1, `<D:propfind xmlns:D="DAV:"><D:prop><x:a xmlns:x="urn:x"/></D:prop></D:propfind>`)
	if o := fs.take(); len(o) != 2+20 {
		t.Fatalf("a dead property opened %d resources", len(o))
	}
	c.expect(207, "PROPFIND", "/d", depth1, "")
	if o := fs.take(); len(o) != 2+20 {
		t.Fatalf("allprop opened %d resources", len(o))
	}
}

// A PROPFIND whose body streams to the handler answers from the body
// callback, streaming its listing there too.
func TestPropfindStreamedRequestBody(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	fs := NewMemFS()
	fill(t, fs, "/d", 1000)
	h := &Handler{FileSystem: fs}
	for _, h2 := range []bool{false, true} {
		c := newClient(t, serve(t, h, config), h2)
		resp, body := c.expect(207, "PROPFIND", "/d", map[string]string{"Depth": "1"},
			`<D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`)
		if resp.ContentLength >= 0 {
			t.Fatalf("h2=%v: Content-Length %d", h2, resp.ContentLength)
		}
		if n := len(parseMS(t, body).Responses); n != 1001 {
			t.Fatalf("h2=%v: %d responses", h2, n)
		}
	}
}
