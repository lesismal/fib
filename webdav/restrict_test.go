//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"io"
	"os"
	"strings"
	"testing"
	"time"

	stdhttp "net/http"

	fibhttp "github.com/lesismal/fib/http"
)

// TestReadOnly checks that a ReadOnly Handler serves reads and refuses every
// change, LOCK included, and that OPTIONS reports class 1 alone.
func TestReadOnly(t *testing.T) {
	fs := NewMemFS()
	w := newClient(t, serve(t, &Handler{FileSystem: fs}, fibhttp.DefaultConfig()), false)
	w.expect(201, "MKCOL", "/d", nil, "")
	w.expect(201, "PUT", "/d/f.txt", nil, "hello")
	for _, h2 := range []bool{false, true} {
		c := newClient(t, serve(t, &Handler{FileSystem: fs, ReadOnly: true}, fibhttp.DefaultConfig()), h2)
		resp, _ := c.expect(200, "OPTIONS", "/d/f.txt", nil, "")
		if got := resp.Header.Get("Dav"); got != "1" {
			t.Fatalf("DAV %q, want 1", got)
		}
		if got := resp.Header.Get("Allow"); got != readOnlyAllowed {
			t.Fatalf("Allow %q", got)
		}
		resp, _ = c.expect(200, "OPTIONS", "/missing", nil, "")
		if got := resp.Header.Get("Allow"); got != "OPTIONS" {
			t.Fatalf("Allow of a missing resource %q", got)
		}
		if _, body := c.expect(200, "GET", "/d/f.txt", nil, ""); body != "hello" {
			t.Fatalf("GET %q", body)
		}
		c.expect(200, "HEAD", "/d/f.txt", nil, "")
		c.expect(207, "PROPFIND", "/d", map[string]string{"Depth": "1"}, "")
		for _, m := range []string{"PUT", "DELETE", "MKCOL", "COPY", "MOVE", "PROPPATCH", "LOCK", "UNLOCK", "POST"} {
			resp, _ := c.expect(405, m, "/d/f.txt", map[string]string{"Destination": "/d/g.txt"}, "x")
			if got := resp.Header.Get("Allow"); got != readOnlyAllowed {
				t.Fatalf("%s: Allow %q", m, got)
			}
		}
	}
	if _, err := fs.Stat(t.Context(), "/d/g.txt"); err == nil {
		t.Fatal("a ReadOnly Handler made /d/g.txt")
	}
}

// TestHide checks that hidden names are answered 404, refused as a
// destination, and left out of PROPFIND and listings, while their
// collection's DELETE takes them along.
func TestHide(t *testing.T) {
	h := &Handler{FileSystem: NewMemFS(), Hide: func(name string) bool { return strings.HasPrefix(name, ".") }}
	c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
	c.expect(201, "MKCOL", "/d", nil, "")
	c.expect(201, "PUT", "/d/f.txt", nil, "x")
	// Made where it is not hidden, then hidden by a direct write.
	if err := h.FileSystem.Mkdir(t.Context(), "/d/.git", 0o777); err != nil {
		t.Fatal(err)
	}
	f, err := h.FileSystem.OpenFile(t.Context(), "/d/.env", os.O_CREATE|os.O_WRONLY, 0o666)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	for _, target := range []string{"/d/.env", "/d/.git", "/d/.git/config", "/.x"} {
		c.expect(404, "GET", target, nil, "")
		c.expect(404, "PROPFIND", target, map[string]string{"Depth": "0"}, "")
		c.expect(404, "PUT", target, nil, "y")
		c.expect(404, "MKCOL", target, nil, "")
		c.expect(404, "DELETE", target, nil, "")
	}
	c.expect(403, "COPY", "/d/f.txt", map[string]string{"Destination": "/d/.f"}, "")
	c.expect(403, "MOVE", "/d/f.txt", map[string]string{"Destination": "/.d/f.txt"}, "")
	_, body := c.expect(207, "PROPFIND", "/d", map[string]string{"Depth": "1"}, "")
	if hrefs := strings.Join(parseMS(t, body).hrefs(), " "); hrefs != "/d/ /d/f.txt" {
		t.Fatalf("PROPFIND lists %s", hrefs)
	}
	if _, body := c.expect(200, "GET", "/d/", nil, ""); strings.Contains(body, ".env") || strings.Contains(body, ".git") || !strings.Contains(body, "f.txt") {
		t.Fatalf("listing %q", body)
	}
	c.expect(204, "DELETE", "/d", nil, "")
	if _, err := h.FileSystem.Stat(t.Context(), "/d/.env"); err == nil {
		t.Fatal("DELETE of /d left /d/.env")
	}
}

// TestNoListing checks that NoListing refuses GET of a collection, and
// still serves its files and PROPFIND.
func TestNoListing(t *testing.T) {
	h := &Handler{FileSystem: NewMemFS(), NoListing: true}
	c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
	c.expect(201, "MKCOL", "/d", nil, "")
	c.expect(201, "PUT", "/d/f.txt", nil, "x")
	c.expect(403, "GET", "/d/", nil, "")
	c.expect(403, "HEAD", "/", nil, "")
	c.expect(200, "GET", "/d/f.txt", nil, "")
	c.expect(207, "PROPFIND", "/d", map[string]string{"Depth": "1"}, "")
}

// TestMaxPutBytes checks that a PUT over MaxPutBytes is answered 413: by
// its Content-Length before anything is looked up, and when streamed, at
// once, before the client has sent the rest, leaving the target as it was
// and no temporary file.
func TestMaxPutBytes(t *testing.T) {
	const limit = 64 << 10
	for _, stream := range []bool{false, true} {
		for _, h2 := range []bool{false, true} {
			dir := t.TempDir()
			fs, err := NewDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = fs.Close() })
			config := fibhttp.DefaultConfig()
			config.StreamRequestBody = stream
			c := newClient(t, serve(t, &Handler{FileSystem: fs, MaxPutBytes: limit}, config), h2)
			c.expect(201, "PUT", "/f", nil, "old")
			c.expect(204, "PUT", "/f", nil, strings.Repeat("a", limit))
			c.expect(413, "PUT", "/f", nil, strings.Repeat("b", limit+1))

			// Chunked: no Content-Length. The body stops past the limit
			// until the answer has come.
			pr, pw := io.Pipe()
			go func() {
				_, _ = pw.Write([]byte(strings.Repeat("c", 2*limit)))
				if !stream {
					// A buffered body is answered once it is whole.
					_ = pw.Close()
				}
			}()
			req, err := stdhttp.NewRequest("PUT", c.base+"/f", pr)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := c.c.Do(req)
			if err != nil {
				t.Fatalf("stream=%v h2=%v: chunked PUT: %v", stream, h2, err)
			}
			_ = pw.CloseWithError(io.ErrUnexpectedEOF)
			_ = resp.Body.Close()
			if resp.StatusCode != 413 {
				t.Fatalf("stream=%v h2=%v: chunked PUT past the limit: %d, want 413", stream, h2, resp.StatusCode)
			}
			c.c.Transport.(*stdhttp.Transport).CloseIdleConnections()
			if _, body := c.expect(200, "GET", "/f", nil, ""); body != strings.Repeat("a", limit) {
				t.Fatalf("stream=%v h2=%v: the target changed to %d bytes", stream, h2, len(body))
			}
			deadline := time.Now().Add(testTimeout)
			for {
				entries, err := os.ReadDir(dir)
				if err != nil {
					t.Fatal(err)
				}
				if len(entries) == 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("stream=%v h2=%v: %d entries left, want only f", stream, h2, len(entries))
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
	}
}
