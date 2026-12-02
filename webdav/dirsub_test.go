//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	fibhttp "github.com/lesismal/fib/http"
)

// TestDirSub checks that a Sub serves its directory as the root: names,
// hrefs and dead properties are its own, its root can be neither removed
// nor moved, it reaches nothing outside, and its properties are its
// parent's.
func TestDirSub(t *testing.T) {
	root := t.TempDir()
	d, err := NewDir(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	ctx := t.Context()
	if err := d.Mkdir(ctx, "/alice", 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "secret"), []byte("s"), 0o666); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"/.davprops", "/a\x00b"} {
		if _, err := d.Sub(bad); err == nil {
			t.Fatalf("Sub(%q) made", bad)
		}
	}
	if same, err := d.Sub("/"); err != nil || same != d {
		t.Fatalf("Sub(/) = %v, %v", same, err)
	}
	sub, err := d.Sub("/alice")
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	c := newClient(t, serve(t, &Handler{Prefix: "/dav", FileSystem: sub}, fibhttp.DefaultConfig()), false)
	c.expect(201, "MKCOL", "/dav/d", nil, "")
	c.expect(201, "PUT", "/dav/d/f.txt", nil, "hello")
	if b, err := os.ReadFile(filepath.Join(root, "alice", "d", "f.txt")); err != nil || string(b) != "hello" {
		t.Fatalf("on disk %q, %v", b, err)
	}
	_, body := c.expect(207, "PROPFIND", "/dav/", map[string]string{"Depth": "1"}, "")
	if hrefs := strings.Join(parseMS(t, body).hrefs(), " "); hrefs != "/dav/ /dav/d/" {
		t.Fatalf("PROPFIND lists %s", hrefs)
	}
	c.expect(404, "GET", "/dav/secret", nil, "")
	c.expect(404, "GET", "/dav/../secret", nil, "")
	c.expect(403, "DELETE", "/dav/", nil, "")
	c.expect(403, "MOVE", "/dav/", map[string]string{"Destination": "/dav/x"}, "")
	if _, err := os.Stat(filepath.Join(root, "alice")); err != nil {
		t.Fatalf("the Sub's root: %v", err)
	}

	// Dead properties are kept where the parent keeps them.
	c.expect(207, "PROPPATCH", "/dav/d/f.txt", nil, `<?xml version="1.0"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:Z="urn:x"><D:set><D:prop><Z:color>red</Z:color></D:prop></D:set></D:propertyupdate>`)
	props, err := d.deadProps("/alice/d/f.txt")
	if err != nil || len(props) != 1 {
		t.Fatalf("the parent's dead properties of the file: %v, %v", props, err)
	}
	c.expect(201, "COPY", "/dav/d/f.txt", map[string]string{"Destination": "/dav/g.txt"}, "")
	if props, err := sub.deadProps("/g.txt"); err != nil || len(props) != 1 {
		t.Fatalf("the copy's dead properties: %v, %v", props, err)
	}

	// A symbolic link out of the parent's directory leads nowhere.
	if runtime.GOOS != "windows" {
		outside := t.TempDir()
		if err := os.WriteFile(filepath.Join(outside, "o"), []byte("o"), 0o666); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(root, "alice", "out")); err != nil {
			t.Fatal(err)
		}
		if resp, _ := c.do("GET", "/dav/out/o", nil, ""); resp.StatusCode == 200 {
			t.Fatal("a symbolic link led out")
		}
	}

	// A Sub whose directory is not there answers as for a missing one.
	gone, err := d.Sub("/bob")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gone.Stat(ctx, "/"); !os.IsNotExist(err) {
		t.Fatalf("Stat of a missing Sub's root: %v", err)
	}
	nested, err := sub.Sub("/d")
	if err != nil {
		t.Fatal(err)
	}
	if info, err := nested.Stat(ctx, "/f.txt"); err != nil || info.Size() != 5 {
		t.Fatalf("a Sub of a Sub: %v, %v", info, err)
	}
	if _, _, err := sub.Quota(ctx, "/"); err != nil && err != errNoQuota {
		t.Fatalf("Quota of a Sub: %v", err)
	}
}
