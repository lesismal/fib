//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	fibhttp "github.com/lesismal/fib/http"
)

// TestActiveContentSandboxed checks that GET and HEAD of an uploaded file a
// browser would run script in answer with a CSP sandbox, and every file with
// nosniff, with Offload and without; and that InlineActiveContent leaves the
// sandbox out.
func TestActiveContentSandboxed(t *testing.T) {
	for _, offload := range []bool{false, true} {
		for _, inline := range []bool{false, true} {
			h := &Handler{FileSystem: NewMemFS(), InlineActiveContent: inline}
			if offload {
				h.Offload = newTestPool(t, 2).offload
			}
			c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
			for name, active := range map[string]bool{
				"/x.html": true, "/x.svg": true, "/x.xml": true, "/x.js": true,
				"/x.txt": false, "/x.png": false, "/x": false,
			} {
				c.expect(201, "PUT", name, nil, "<script>alert(1)</script>")
				for _, method := range []string{"GET", "HEAD"} {
					resp, _ := c.expect(200, method, name, nil, "")
					if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
						t.Errorf("offload %v: %s %s: X-Content-Type-Options %q", offload, method, name, got)
					}
					csp := resp.Header.Get("Content-Security-Policy")
					if want := active && !inline; (csp == "sandbox") != want {
						t.Errorf("offload %v, inline %v: %s %s (%s): Content-Security-Policy %q",
							offload, inline, method, name, resp.Header.Get("Content-Type"), csp)
					}
				}
			}
		}
	}
	for ctype, want := range map[string]bool{
		"text/html; charset=utf-8": true, "application/atom+xml": true, "text/plain": false,
		"image/png": false, ";;": true,
	} {
		if activeContent(ctype) != want {
			t.Errorf("activeContent(%q) = %v", ctype, !want)
		}
	}
}

// TestListingBounded checks that a collection's HTML listing shows at most
// MaxListing members, DefaultMaxListing when zero, hidden ones not counted,
// says that it left the rest out, and lists them all when it is negative.
func TestListingBounded(t *testing.T) {
	fs := NewMemFS()
	ctx := context.Background()
	if err := fs.Mkdir(ctx, "/big", 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range DefaultMaxListing + 1 {
		f, err := fs.OpenFile(ctx, fmt.Sprintf("/big/f%05d", i), os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	for _, name := range []string{"/a", "/b", "/c", "/d", "/hidden"} {
		f, err := fs.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	for _, tc := range []struct {
		dir         string
		limit, want int
		truncated   bool
	}{
		{dir: "/", limit: 3, want: 3, truncated: true},
		{dir: "/", limit: 5, want: 5},
		{dir: "/", limit: -1, want: 5},
		{dir: "/big/", limit: 0, want: DefaultMaxListing, truncated: true},
		{dir: "/big/", limit: -1, want: DefaultMaxListing + 1},
	} {
		h := &Handler{FileSystem: fs, MaxListing: tc.limit, Hide: func(n string) bool { return n == "hidden" }}
		c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
		_, body := c.expect(200, "GET", tc.dir, nil, "")
		items := strings.Count(body, "<li>")
		if tc.dir != "/" {
			items-- // "../"
		}
		if items != tc.want || strings.Contains(body, "left out") != tc.truncated || strings.Contains(body, "hidden") {
			t.Errorf("MaxListing %d, %s: %d members listed, truncated %v",
				tc.limit, tc.dir, items, strings.Contains(body, "left out"))
		}
	}
}
