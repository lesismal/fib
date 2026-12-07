//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// tempMembers lists the reserved members of a collection, read past the
// Handler.
func tempMembers(t *testing.T, fs FileSystem, dir string) []string {
	t.Helper()
	f, err := fs.OpenFile(context.Background(), dir, os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	infos, err := f.Readdir(0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, info := range infos {
		if isTempMember(info.Name()) {
			names = append(names, info.Name())
		}
	}
	return names
}

// waitFor polls cond until it holds, failing the test past testTimeout.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestIsReserved(t *testing.T) {
	for name, want := range map[string]bool{
		"/":                     false,
		"/a":                    false,
		"/a/.fib-webdav":        false,
		"/.fib-webdav-x":        true,
		"/a/.fib-webdav-x":      true,
		"/a/.fib-webdav-x/b":    true,
		"/.fib-webdav-/b":       true,
		"/a.fib-webdav-x":       false,
		"/fib-webdav-x/.hidden": false,
		"/.FIB-WEBDAV-x":        true,
		"/a/.Fib-WebDav-x/b":    true,
	} {
		if got := isReserved(name); got != want {
			t.Errorf("isReserved(%q) = %v, want %v", name, got, want)
		}
	}
}

// TestAbortedStreamedPut cuts a streamed PUT off part way: until then a GET
// reads the old content whole, and after it the old content is still there
// and the temporary file is gone.
func TestAbortedStreamedPut(t *testing.T) {
	run := func(t *testing.T, fs FileSystem) {
		config := fibhttp.DefaultConfig()
		config.StreamRequestBody = true
		config.StreamRequestBodyThreshold = 0
		base := serve(t, &Handler{FileSystem: fs}, config)
		c := newClient(t, base, false)
		c.expect(201, "PUT", "/f", nil, "old content")

		conn, err := net.DialTimeout("tcp", strings.TrimPrefix(base, "http://"), testTimeout)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(testTimeout))
		head := "PUT /f HTTP/1.1\r\nHost: x\r\nContent-Length: 1048576\r\n\r\n"
		if _, err := conn.Write([]byte(head + strings.Repeat("n", 4096))); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the temporary file", func() bool { return len(tempMembers(t, fs, "/")) == 1 })
		if _, body := c.expect(200, "GET", "/f", nil, ""); body != "old content" {
			t.Fatalf("GET during the upload read %q", body)
		}
		_ = conn.Close()
		waitFor(t, "the temporary file to go", func() bool { return len(tempMembers(t, fs, "/")) == 0 })
		if _, body := c.expect(200, "GET", "/f", nil, ""); body != "old content" {
			t.Fatalf("aborted PUT left %q", body)
		}

		// A streamed PUT that completes replaces the content.
		c.expect(204, "PUT", "/f", nil, "new")
		if _, body := c.expect(200, "GET", "/f", nil, ""); body != "new" {
			t.Fatalf("PUT stored %q", body)
		}
		if names := tempMembers(t, fs, "/"); len(names) != 0 {
			t.Fatalf("temporary files left: %v", names)
		}
	}
	t.Run("MemFS", func(t *testing.T) { run(t, NewMemFS()) })
	t.Run("Dir", func(t *testing.T) {
		dir, err := NewDir(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = dir.Close() })
		run(t, dir)
	})
}

// TestPutKeepsModeAndProps checks that a PUT over a file keeps its
// permission bits on a Dir and its dead properties on a MemFS.
func TestPutKeepsModeAndProps(t *testing.T) {
	c, _ := setup(t)
	c.expect(201, "PUT", "/f", nil, "one")
	c.expect(207, "PROPPATCH", "/f", nil, propSet(`<x:color xmlns:x="urn:x">red</x:color>`))
	c.expect(204, "PUT", "/f", nil, "two")
	ms := parseMS(t, c.expectProp("/f", `<x:color xmlns:x="urn:x"/>`))
	if p, status, ok := ms.Responses[0].prop("urn:x", "color"); !ok || p.Inner != "red" || !strings.Contains(status, "200") {
		t.Fatalf("dead property lost by PUT: %+v %q", p, status)
	}

	if runtime.GOOS == "windows" {
		return
	}
	root := t.TempDir()
	dir, err := NewDir(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	if err := os.WriteFile(filepath.Join(root, "f"), []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(root, "f"), 0o640); err != nil {
		t.Fatal(err)
	}
	dc := newClient(t, serve(t, &Handler{FileSystem: dir}, fibhttp.DefaultConfig()), false)
	dc.expect(204, "PUT", "/f", nil, "two")
	info, err := os.Stat(filepath.Join(root, "f"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o640 {
		t.Fatalf("PUT changed the mode to %v", info.Mode().Perm())
	}
}

// faultFS fails the operations its hooks pick.
type faultFS struct {
	FileSystem
	mu     sync.Mutex
	rename func(oldName, newName string) bool
	open   func(name string) bool
}

var errFault = errors.New("injected fault")

func (f *faultFS) set(rename func(o, n string) bool, open func(string) bool) {
	f.mu.Lock()
	f.rename, f.open = rename, open
	f.mu.Unlock()
}

func (f *faultFS) Rename(ctx context.Context, oldName, newName string) error {
	f.mu.Lock()
	fail := f.rename != nil && f.rename(oldName, newName)
	f.mu.Unlock()
	if fail {
		return fmt.Errorf("rename %s %s: %w", oldName, newName, errFault)
	}
	return f.FileSystem.Rename(ctx, oldName, newName)
}

func (f *faultFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (File, error) {
	f.mu.Lock()
	fail := f.open != nil && f.open(name)
	f.mu.Unlock()
	if fail {
		return nil, fmt.Errorf("open %s: %w", name, errFault)
	}
	return f.FileSystem.OpenFile(ctx, name, flag, perm)
}

// TestFailedOverwriteKeepsDestination makes PUT, MOVE and COPY with
// Overwrite fail at their last step, or part way, and checks that the
// destination is as it was and no temporary resource is left.
func TestFailedOverwriteKeepsDestination(t *testing.T) {
	fs := &faultFS{FileSystem: NewMemFS()}
	c := newClient(t, serve(t, &Handler{FileSystem: fs}, fibhttp.DefaultConfig()), false)
	c.expect(201, "PUT", "/a", nil, "A")
	c.expect(201, "PUT", "/b", nil, "B")
	c.expect(201, "MKCOL", "/d", nil, "")
	c.expect(201, "PUT", "/d/x", nil, "X")
	c.expect(201, "MKCOL", "/src", nil, "")
	c.expect(201, "MKCOL", "/src/sub", nil, "")
	c.expect(201, "PUT", "/src/one", nil, "1")
	c.expect(201, "PUT", "/src/sub/two", nil, "2")

	check := func(step string) {
		t.Helper()
		fs.set(nil, nil)
		for target, want := range map[string]string{"/a": "A", "/b": "B", "/d/x": "X", "/src/sub/two": "2"} {
			if _, body := c.expect(200, "GET", target, nil, ""); body != want {
				t.Fatalf("%s: %s holds %q, want %q", step, target, body, want)
			}
		}
		for _, dir := range []string{"/", "/d", "/src"} {
			if names := tempMembers(t, fs, dir); len(names) != 0 {
				t.Fatalf("%s: temporary resources left in %s: %v", step, dir, names)
			}
		}
	}
	// into fails every rename onto dst but the one that moves what was
	// there back from aside.
	into := func(dst string) func(o, n string) bool {
		aside := ""
		return func(o, n string) bool {
			if o == dst {
				aside = n
			}
			return n == dst && o != aside
		}
	}

	// PUT whose temporary file cannot be renamed into place.
	fs.set(into("/b"), nil)
	c.expect(500, "PUT", "/b", nil, "new")
	check("PUT")

	// MOVE of a file over a file, and over a collection.
	fs.set(func(o, n string) bool { return o == "/a" }, nil)
	c.expect(500, "MOVE", "/a", map[string]string{"Destination": "/b"}, "")
	check("MOVE over a file")
	fs.set(func(o, n string) bool { return o == "/a" }, nil)
	c.expect(500, "MOVE", "/a", map[string]string{"Destination": "/d"}, "")
	check("MOVE over a collection")

	// COPY that fails part way, and one that fails putting the copy in place.
	fs.set(nil, func(name string) bool { return name == "/src/sub/two" })
	c.expect(500, "COPY", "/src", map[string]string{"Destination": "/d"}, "")
	check("COPY failing part way")
	fs.set(into("/d"), nil)
	c.expect(500, "COPY", "/src", map[string]string{"Destination": "/d"}, "")
	check("COPY failing to replace")
	fs.set(nil, func(name string) bool { return name == "/src/sub/two" })
	c.expect(500, "COPY", "/src", map[string]string{"Destination": "/new"}, "")
	check("COPY to a new name")
	c.expect(404, "PROPFIND", "/new", map[string]string{"Depth": "0"}, "")

	// And when nothing fails, the overwrites go through.
	c.expect(204, "COPY", "/src", map[string]string{"Destination": "/d"}, "")
	c.expect(404, "GET", "/d/x", nil, "")
	c.expect(200, "GET", "/d/sub/two", nil, "")
	c.expect(204, "MOVE", "/a", map[string]string{"Destination": "/b"}, "")
	if _, body := c.expect(200, "GET", "/b", nil, ""); body != "A" {
		t.Fatalf("MOVE over /b left %q", body)
	}
	if names := tempMembers(t, fs, "/"); len(names) != 0 {
		t.Fatalf("temporary resources left: %v", names)
	}
}

// TestReservedNames checks that temporary names can be neither addressed
// nor seen.
func TestReservedNames(t *testing.T) {
	c, h := setup(t)
	ctx := context.Background()
	c.expect(201, "MKCOL", "/dir", nil, "")
	c.expect(201, "PUT", "/dir/visible", nil, "v")
	// A temporary file, as a PUT in progress leaves it.
	f, err := h.FileSystem.OpenFile(ctx, "/dir/"+tempPrefix+"0123", os.O_RDWR|os.O_CREATE, 0o666)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte("partial"))
	_ = f.Close()

	hidden := "/dir/" + tempPrefix + "0123"
	for _, method := range []string{"GET", "HEAD", "PUT", "DELETE", "MKCOL", "PROPFIND", "PROPPATCH", "LOCK", "COPY", "MOVE", "OPTIONS"} {
		c.expect(403, method, hidden, map[string]string{"Destination": "/elsewhere"}, "")
	}
	c.expect(403, "PUT", "/"+tempPrefix+"new", nil, "x")
	c.expect(403, "COPY", "/dir/visible", map[string]string{"Destination": "/" + tempPrefix + "x"}, "")
	c.expect(403, "MOVE", "/dir/visible", map[string]string{"Destination": c.base + hidden}, "")
	c.expect(412, "PUT", "/dir/visible", map[string]string{"If": "<" + c.base + hidden + `> (["x"])`}, "y")

	_, listing := c.expect(200, "GET", "/dir/", nil, "")
	if strings.Contains(listing, tempPrefix) || !strings.Contains(listing, "visible") {
		t.Fatalf("listing %q", listing)
	}
	_, body := c.expect(207, "PROPFIND", "/dir", map[string]string{"Depth": "1"}, "")
	if strings.Contains(body, tempPrefix) || !strings.Contains(body, "visible") {
		t.Fatalf("PROPFIND lists %q", body)
	}
	c.expect(201, "COPY", "/dir", map[string]string{"Destination": "/copy"}, "")
	if names := tempMembers(t, h.FileSystem, "/copy"); len(names) != 0 {
		t.Fatalf("COPY copied temporary files: %v", names)
	}
	c.expect(200, "GET", "/copy/visible", nil, "")
}
