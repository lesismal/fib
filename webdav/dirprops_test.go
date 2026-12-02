//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	stdhttp "net/http"

	fibhttp "github.com/lesismal/fib/http"
)

// newDirClient serves a Dir on a fresh directory, returning the directory's
// path too.
func newDirClient(t *testing.T) (*client, *Dir, string) {
	t.Helper()
	root := t.TempDir()
	dir, err := NewDir(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	return newClient(t, serve(t, &Handler{FileSystem: dir, AllowPropfindInfinity: true}, fibhttp.DefaultConfig()), false), dir, root
}

// propValue reads one property of target, "" with ok false when it is not
// found.
func (c *client) propValue(target, space, local string) (string, bool) {
	c.t.Helper()
	body := c.expectProp(target, `<x:`+local+` xmlns:x="`+space+`"/>`)
	p, status, ok := parseMS(c.t, body).Responses[0].prop(space, local)
	if !ok || !strings.Contains(status, "200") {
		return "", false
	}
	return p.Inner, true
}

func TestDirDeadProps(t *testing.T) {
	c, dir, root := newDirClient(t)
	set := func(target, props string) {
		t.Helper()
		_, body := c.expect(207, "PROPPATCH", target, nil, propSet(props))
		if !strings.Contains(body, "200 OK") || strings.Contains(body, "403") {
			t.Fatalf("PROPPATCH %s: %s", target, body)
		}
	}
	want := func(target, space, local, value string) {
		t.Helper()
		got, ok := c.propValue(target, space, local)
		if value == "" {
			if ok {
				t.Fatalf("%s %s: still there: %q", target, local, got)
			}
			return
		}
		if !ok || got != value {
			t.Fatalf("%s %s = %q %v, want %q", target, local, got, ok, value)
		}
	}

	c.expect(201, "MKCOL", "/d", nil, "")
	c.expect(201, "PUT", "/d/f.txt", nil, "f")
	set("/d/f.txt", `<x:a xmlns:x="urn:x">one</x:a><x:b xmlns:x="urn:x" xml:lang="en">two</x:b>`)
	set("/d", `<x:c xmlns:x="urn:x">dir</x:c>`)
	set("/", `<x:r xmlns:x="urn:x">root</x:r>`)
	want("/d/f.txt", "urn:x", "a", "one")
	want("/d/f.txt", "urn:x", "b", "two")
	want("/d", "urn:x", "c", "dir")
	want("/", "urn:x", "r", "root")

	// allprop lists them, and the sidecar directories are no member of any
	// collection, in PROPFIND or in a GET listing.
	_, body := c.expect(207, "PROPFIND", "/", map[string]string{"Depth": "infinity"}, "")
	if !strings.Contains(body, ">one<") || strings.Contains(body, propsDir) {
		t.Fatalf("allprop: %s", body)
	}
	if got := strings.Join(parseMS(t, body).hrefs(), " "); got != "/ /d/ /d/f.txt" {
		t.Fatalf("hrefs %s", got)
	}
	if _, body := c.expect(200, "GET", "/d/", nil, ""); strings.Contains(body, propsDir) {
		t.Fatalf("listing: %s", body)
	}
	// Nor can a request reach them, in any case.
	for _, target := range []string{"/.davprops", "/d/.davprops/f.txt", "/.DAVPROPS", "/d/.davprops-x"} {
		c.expect(403, "GET", target, nil, "")
		c.expect(403, "PROPFIND", target, nil, "")
		c.expect(403, "PROPPATCH", target, nil, propSet(`<x:a xmlns:x="urn:x">1</x:a>`))
		// PUT below a reserved name finds no parent collection.
		if resp, _ := c.do("PUT", target, nil, "x"); resp.StatusCode != 403 && resp.StatusCode != 409 {
			t.Fatalf("PUT %s: %d", target, resp.StatusCode)
		}
	}
	c.expect(403, "MKCOL", "/.davprops", nil, "")
	c.expect(403, "COPY", "/d/f.txt", map[string]string{"Destination": "/.davprops"}, "")
	c.expect(403, "MOVE", "/d/f.txt", map[string]string{"Destination": "/d/.DavProps"}, "")

	// Removal.
	_, body = c.expect(207, "PROPPATCH", "/d/f.txt", nil,
		`<D:propertyupdate xmlns:D="DAV:"><D:remove><D:prop><x:b xmlns:x="urn:x"/></D:prop></D:remove></D:propertyupdate>`)
	if !strings.Contains(body, "200 OK") {
		t.Fatalf("remove: %s", body)
	}
	want("/d/f.txt", "urn:x", "b", "")

	// A PUT over the file keeps them.
	c.expect(204, "PUT", "/d/f.txt", nil, "f2")
	want("/d/f.txt", "urn:x", "a", "one")

	// COPY copies them, a collection's members' too; MOVE takes them along.
	c.expect(201, "COPY", "/d", map[string]string{"Destination": "/e"}, "")
	want("/e", "urn:x", "c", "dir")
	want("/e/f.txt", "urn:x", "a", "one")
	c.expect(201, "MOVE", "/e/f.txt", map[string]string{"Destination": "/g.txt"}, "")
	want("/g.txt", "urn:x", "a", "one")
	c.expect(201, "MOVE", "/e", map[string]string{"Destination": "/d/h"}, "")
	want("/d/h", "urn:x", "c", "dir")
	c.expect(201, "PUT", "/d/h/i", nil, "i")
	set("/d/h/i", `<x:i xmlns:x="urn:x">i</x:i>`)
	c.expect(201, "MOVE", "/d/h", map[string]string{"Destination": "/h"}, "")
	want("/h/i", "urn:x", "i", "i")
	want("/h", "urn:x", "c", "dir")
	// MOVE over a resource with properties of its own replaces them.
	set("/g.txt", `<x:z xmlns:x="urn:x">z</x:z>`)
	c.expect(204, "MOVE", "/d/f.txt", map[string]string{"Destination": "/h/i"}, "")
	want("/h/i", "urn:x", "i", "")
	want("/h/i", "urn:x", "a", "one")

	// DELETE takes them with it: a new resource of the same name has none.
	c.expect(204, "DELETE", "/g.txt", nil, "")
	c.expect(201, "PUT", "/g.txt", nil, "new")
	want("/g.txt", "urn:x", "a", "")
	c.expect(204, "DELETE", "/h", nil, "")
	c.expect(201, "MKCOL", "/h", nil, "")
	want("/h", "urn:x", "c", "")

	// A file renamed over another, as an upload through a temporary file
	// is, keeps the replaced one's properties when it has none.
	ctx := context.Background()
	c.expect(201, "PUT", "/tmp-upload", nil, "uploaded")
	if err := dir.Rename(ctx, "/tmp-upload", "/g.txt"); err != nil {
		t.Fatal(err)
	}
	set("/g.txt", `<x:k xmlns:x="urn:x">kept</x:k>`)
	c.expect(201, "PUT", "/tmp-upload", nil, "uploaded again")
	if err := dir.Rename(ctx, "/tmp-upload", "/g.txt"); err != nil {
		t.Fatal(err)
	}
	want("/g.txt", "urn:x", "k", "kept")

	// A sidecar file left behind by a crash is not inherited.
	stale := filepath.Join(root, propsDir, "stale")
	if err := os.WriteFile(stale, []byte(`[{"ns":"urn:x","name":"old","xml":"old"}]`), 0o644); err != nil {
		t.Fatal(err)
	}
	c.expect(201, "PUT", "/stale", nil, "s")
	want("/stale", "urn:x", "old", "")

	// Nothing but sidecar files is left in the sidecar directories.
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err == nil && strings.HasPrefix(info.Name(), propsDir+"-tmp") {
			t.Errorf("temporary file left: %s", p)
		}
		return nil
	})
}

// TestDirWin32Props sends the PROPPATCH Windows' WebDAV client sends after
// an upload: it is answered 200, and sets the file's modification time.
func TestDirWin32Props(t *testing.T) {
	c, _, root := newDirClient(t)
	c.expect(201, "PUT", "/w.txt", nil, "w")
	mtime := time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC)
	stamp := mtime.Format(stdhttp.TimeFormat)
	_, body := c.expect(207, "PROPPATCH", "/w.txt", nil, `<?xml version="1.0" encoding="utf-8" ?>
<D:propertyupdate xmlns:D="DAV:" xmlns:Z="urn:schemas-microsoft-com:"><D:set><D:prop>
<Z:Win32CreationTime>`+stamp+`</Z:Win32CreationTime>
<Z:Win32LastAccessTime>`+stamp+`</Z:Win32LastAccessTime>
<Z:Win32LastModifiedTime>`+stamp+`</Z:Win32LastModifiedTime>
<Z:Win32FileAttributes>00000020</Z:Win32FileAttributes>
</D:prop></D:set></D:propertyupdate>`)
	if strings.Count(body, "200 OK") != 1 || strings.Contains(body, "403") {
		t.Fatalf("PROPPATCH: %s", body)
	}
	info, err := os.Stat(filepath.Join(root, "w.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(mtime) {
		t.Fatalf("mtime %v, want %v", info.ModTime(), mtime)
	}
	if v, ok := c.propValue("/w.txt", "urn:schemas-microsoft-com:", "Win32FileAttributes"); !ok || v != "00000020" {
		t.Fatalf("Win32FileAttributes %q %v", v, ok)
	}
	if v, ok := c.propValue("/w.txt", "DAV:", "getlastmodified"); !ok || v != mtime.Format(stdhttp.TimeFormat) {
		t.Fatalf("getlastmodified %q", v)
	}
	// A copy keeps the time, as it keeps the property.
	c.expect(201, "COPY", "/w.txt", map[string]string{"Destination": "/c.txt"}, "")
	if info, err := os.Stat(filepath.Join(root, "c.txt")); err != nil || !info.ModTime().Equal(mtime) {
		t.Fatalf("copy: mtime %v %v, want %v", info.ModTime(), err, mtime)
	}
	// New content written over the file gets a time of its own, though the
	// property is kept.
	c.expect(204, "PUT", "/w.txt", nil, "x")
	if info, err := os.Stat(filepath.Join(root, "w.txt")); err != nil || info.ModTime().Before(time.Now().Add(-time.Minute)) {
		t.Fatalf("PUT over: mtime %v %v", info.ModTime(), err)
	}
}

func TestCreationDate(t *testing.T) {
	check := func(t *testing.T, c *client, required bool) {
		before := time.Now().Add(-time.Minute)
		c.expect(201, "PUT", "/f", nil, "f")
		c.expect(201, "MKCOL", "/d", nil, "")
		for _, target := range []string{"/f", "/d"} {
			v, ok := c.propValue(target, "DAV:", "creationdate")
			if !ok {
				if required {
					t.Fatalf("%s: no creationdate", target)
				}
				t.Logf("%s: no creationdate on this file system", target)
				continue
			}
			ct, err := time.Parse(time.RFC3339, v)
			if err != nil || ct.Before(before) || ct.After(time.Now().Add(time.Minute)) {
				t.Fatalf("%s: creationdate %q %v", target, v, err)
			}
		}
		// allprop has it, where there is one.
		_, body := c.expect(207, "PROPFIND", "/f", map[string]string{"Depth": "0"}, "")
		if required && !strings.Contains(body, "creationdate") {
			t.Fatalf("allprop: %s", body)
		}
	}
	t.Run("MemFS", func(t *testing.T) {
		c, _ := setup(t)
		check(t, c, true)
	})
	t.Run("Dir", func(t *testing.T) {
		c, _, _ := newDirClient(t)
		// Linux has one where the file system records it, through statx.
		required := runtime.GOOS == "darwin" || runtime.GOOS == "windows" || runtime.GOOS == "freebsd"
		check(t, c, required)
	})
}

func TestQuota(t *testing.T) {
	quota := `<D:quota-available-bytes/><D:quota-used-bytes/>`
	t.Run("Dir", func(t *testing.T) {
		c, _, _ := newDirClient(t)
		c.expect(201, "PUT", "/f", nil, "f")
		for _, target := range []string{"/", "/f"} {
			ms := parseMS(t, c.expectProp(target, quota))
			for _, local := range []string{"quota-available-bytes", "quota-used-bytes"} {
				p, status, ok := ms.Responses[0].prop("DAV:", local)
				if runtime.GOOS == "netbsd" {
					if !strings.Contains(status, "404") {
						t.Fatalf("%s %s on NetBSD: %q", target, local, status)
					}
					continue
				}
				n, err := strconv.ParseInt(p.Inner, 10, 64)
				if !ok || !strings.Contains(status, "200") || err != nil || n < 0 {
					t.Fatalf("%s %s = %q %q", target, local, p.Inner, status)
				}
			}
		}
		// Neither allprop nor propname lists them (RFC 4331, 3).
		_, body := c.expect(207, "PROPFIND", "/", map[string]string{"Depth": "1"}, "")
		if strings.Contains(body, "quota") {
			t.Fatalf("allprop: %s", body)
		}
		_, body = c.expect(207, "PROPFIND", "/", map[string]string{"Depth": "0"}, `<D:propfind xmlns:D="DAV:"><D:propname/></D:propfind>`)
		if strings.Contains(body, "quota") {
			t.Fatalf("propname: %s", body)
		}
		// They are live: PROPPATCH cannot set them.
		_, body = c.expect(207, "PROPPATCH", "/f", nil, propSet(`<D:quota-used-bytes>1</D:quota-used-bytes>`))
		if !strings.Contains(body, "403") {
			t.Fatalf("PROPPATCH: %s", body)
		}
	})
	t.Run("MemFS", func(t *testing.T) {
		c, _ := setup(t)
		ms := parseMS(t, c.expectProp("/", quota))
		if _, status, _ := ms.Responses[0].prop("DAV:", "quota-used-bytes"); !strings.Contains(status, "404") {
			t.Fatalf("MemFS quota: %q", status)
		}
	})
}

func TestIsPropsElem(t *testing.T) {
	for name, want := range map[string]bool{
		".davprops": true, ".DAVPROPS": true, ".davprops-tmp-1": true, ".DavProps.x": true,
		"davprops": false, ".davprop": false, "a.davprops": false, "x": false,
		"DAVPRO~1": runtime.GOOS == "windows",
	} {
		if got := isPropsElem(name); got != want {
			t.Errorf("isPropsElem(%q) = %v", name, got)
		}
	}
}
