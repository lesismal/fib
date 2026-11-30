package webdav

import (
	"context"
	"encoding/xml"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestMemFSEdges drives MemFS and its files through the calls a Handler
// makes only when something is wrong.
func TestMemFSEdges(t *testing.T) {
	ctx := context.Background()
	fs := NewMemFS()
	nul := "/a\x00b"
	if err := fs.Mkdir(ctx, nul, 0o755); err == nil {
		t.Fatal("Mkdir of a name with NUL")
	}
	if _, err := fs.Stat(ctx, nul); err == nil {
		t.Fatal("Stat of a name with NUL")
	}
	if err := fs.RemoveAll(ctx, nul); err == nil {
		t.Fatal("RemoveAll of a name with NUL")
	}
	if err := fs.Mkdir(ctx, "/no/d", 0o755); !os.IsNotExist(err) {
		t.Fatalf("Mkdir without a parent: %v", err)
	}
	if err := fs.Mkdir(ctx, "/d", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fs.Mkdir(ctx, "/d", 0o755); !os.IsExist(err) {
		t.Fatalf("Mkdir twice: %v", err)
	}
	if _, err := fs.OpenFile(ctx, "/d/none", os.O_RDONLY, 0); !os.IsNotExist(err) {
		t.Fatalf("open of nothing: %v", err)
	}
	if _, err := fs.OpenFile(ctx, "/d", os.O_RDWR, 0); err == nil || err.(*os.PathError).Err.Error() != "is a directory" {
		t.Fatalf("writable open of a collection: %v", err)
	}
	f, err := fs.OpenFile(ctx, "/d/f", os.O_WRONLY|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Read(make([]byte, 1)); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("Read of a write-only file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("second Close: %v", err)
	}
	for name, call := range map[string]func() error{
		"Read":    func() error { _, err := f.Read(nil); return err },
		"Write":   func() error { _, err := f.Write(nil); return err },
		"Seek":    func() error { _, err := f.Seek(0, io.SeekStart); return err },
		"Readdir": func() error { _, err := f.Readdir(0); return err },
		"Stat":    func() error { _, err := f.Stat(); return err },
	} {
		if err := call(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("%s after Close: %v", name, err)
		}
	}
	if _, err := fs.OpenFile(ctx, "/d/f", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0); !os.IsExist(err) {
		t.Fatalf("O_EXCL over a file: %v", err)
	}

	f, err = fs.OpenFile(ctx, "/d/f", os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("!")); err != nil {
		t.Fatal(err)
	}
	if at, err := f.Seek(-1, io.SeekCurrent); err != nil || at != 5 {
		t.Fatalf("SeekCurrent: %d %v", at, err)
	}
	if at, err := f.Seek(-2, io.SeekEnd); err != nil || at != 4 {
		t.Fatalf("SeekEnd: %d %v", at, err)
	}
	if _, err := f.Seek(0, 7); err == nil {
		t.Fatal("Seek with a bad whence")
	}
	if _, err := f.Seek(-10, io.SeekStart); err == nil {
		t.Fatal("Seek before the start")
	}
	if _, err := f.Readdir(0); err == nil {
		t.Fatal("Readdir of a file")
	}
	info, err := f.Stat()
	if err != nil || info.Size() != 6 || info.Sys() != nil {
		t.Fatalf("Stat %v %v", info, err)
	}
	_ = f.Close()

	ro, err := fs.OpenFile(ctx, "/d/f", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ro.Write([]byte("x")); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("Write of a read-only file: %v", err)
	}
	_ = ro.Close()
	dir, err := fs.OpenFile(ctx, "/d", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dir.Read(make([]byte, 1)); err == nil {
		t.Fatal("Read of a collection")
	}
	if infos, err := dir.Readdir(1); err != nil || len(infos) != 1 {
		t.Fatalf("Readdir(1): %v %v", infos, err)
	}
	if _, err := dir.Readdir(1); err != io.EOF {
		t.Fatalf("Readdir past the end: %v", err)
	}
	_ = dir.Close()

	// RemoveAll and Rename at the edges of the tree.
	if err := fs.RemoveAll(ctx, "/"); err == nil {
		t.Fatal("RemoveAll of the root")
	}
	if err := fs.RemoveAll(ctx, "/no/such"); err != nil {
		t.Fatalf("RemoveAll below nothing: %v", err)
	}
	if err := fs.Rename(ctx, nul, "/x"); err == nil {
		t.Fatal("Rename from a name with NUL")
	}
	if err := fs.Rename(ctx, "/none", "/x"); !os.IsNotExist(err) {
		t.Fatalf("Rename of nothing: %v", err)
	}
	if err := fs.Rename(ctx, "/", "/x"); err == nil {
		t.Fatal("Rename of the root")
	}
	if err := fs.Rename(ctx, "/d/f", "/no/f"); !os.IsNotExist(err) {
		t.Fatalf("Rename into nothing: %v", err)
	}
	if err := fs.Rename(ctx, "/d/f", "/"); err == nil {
		t.Fatal("Rename over the root")
	}
	if err := fs.Rename(ctx, "/d/f", "/d//f"); err != nil {
		t.Fatalf("Rename onto itself: %v", err)
	}
	if err := fs.Rename(ctx, "/d", "/d/sub"); err == nil {
		t.Fatal("Rename into itself")
	}
	if err := fs.Mkdir(ctx, "/e", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fs.Rename(ctx, "/e", "/d"); !os.IsExist(err) {
		t.Fatalf("Rename over a collection with members: %v", err)
	}
	if errIsDir.Error() != "is a directory" {
		t.Fatal(errIsDir.Error())
	}
}

// TestDirEdges drives Dir through its refusals, and the listings of its
// files other than Readdir.
func TestDirEdges(t *testing.T) {
	ctx := context.Background()
	if _, err := NewDir(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("NewDir of nothing")
	}
	root := t.TempDir()
	d, err := NewDir(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	for _, bad := range []string{"/a\x00b", "/" + propsDir, "/x/" + propsDir + "-y"} {
		if err := d.Mkdir(ctx, bad, 0o755); err == nil {
			t.Fatalf("Mkdir %q", bad)
		}
		if _, err := d.OpenFile(ctx, bad, os.O_RDONLY, 0); err == nil {
			t.Fatalf("OpenFile %q", bad)
		}
		if err := d.RemoveAll(ctx, bad); err == nil {
			t.Fatalf("RemoveAll %q", bad)
		}
		if err := d.Rename(ctx, bad, "/x"); err == nil {
			t.Fatalf("Rename from %q", bad)
		}
		if err := d.Rename(ctx, "/x", bad); err == nil {
			t.Fatalf("Rename to %q", bad)
		}
		if _, err := d.Stat(ctx, bad); err == nil {
			t.Fatalf("Stat %q", bad)
		}
	}
	if err := d.Mkdir(ctx, "/c", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := d.Mkdir(ctx, "/c", 0o755); err == nil {
		t.Fatal("Mkdir twice")
	}
	if _, err := d.OpenFile(ctx, "/c/none", os.O_RDONLY, 0); err == nil {
		t.Fatal("OpenFile of nothing")
	}
	if err := d.RemoveAll(ctx, "/"); err == nil {
		t.Fatal("RemoveAll of the root")
	}
	if err := d.Rename(ctx, "/", "/x"); err == nil {
		t.Fatal("Rename of the root")
	}
	if err := d.Rename(ctx, "/none", "/x"); err == nil {
		t.Fatal("Rename of nothing")
	}

	// A member with dead properties puts a sidecar directory in /c, which
	// no listing shows.
	for _, n := range []string{"/c/a", "/c/b"} {
		f, err := d.OpenFile(ctx, n, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	f, err := d.OpenFile(ctx, "/c/a", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	holder := f.(DeadPropsHolder)
	if err := holder.Patch([]Proppatch{{Props: []Property{{XMLName: xml.Name{Space: "urn:x", Local: "p"}, InnerXML: []byte("v")}}}}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, err := os.Stat(filepath.Join(root, "c", propsDir)); err != nil {
		t.Fatalf("no sidecar directory: %v", err)
	}
	open := func() *dirFile {
		f, err := d.OpenFile(ctx, "/c", os.O_RDONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return f.(*dirFile)
	}
	entries, err := open().ReadDir(0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"a", "b"}) {
		t.Fatalf("ReadDir: %v", names)
	}
	names, err = open().Readdirnames(0)
	slices.Sort(names)
	if err != nil || !slices.Equal(names, []string{"a", "b"}) {
		t.Fatalf("Readdirnames: %v %v", names, err)
	}
	// One at a time: a batch that is all sidecar is read past, not the end.
	for _, list := range []func(*dirFile) (int, error){
		func(f *dirFile) (int, error) { e, err := f.ReadDir(1); return len(e), err },
		func(f *dirFile) (int, error) { n, err := f.Readdirnames(1); return len(n), err },
	} {
		f, got := open(), 0
		for {
			n, err := list(f)
			got += n
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if got != 2 {
			t.Fatalf("listed %d members one at a time", got)
		}
	}
	closed := open()
	_ = closed.Close()
	if _, err := closed.Stat(); err == nil {
		t.Fatal("Stat of a closed file")
	}
}

// TestXMLRefusals feeds the request body parsers what they must refuse.
func TestXMLRefusals(t *testing.T) {
	const dav = `xmlns:D="DAV:"`
	for name, body := range map[string]string{
		"charset":      `<?xml version="1.0" encoding="latin-9"?><D:propfind ` + dav + `><D:allprop/></D:propfind>`,
		"empty prefix": `<D:propfind ` + dav + `><D:prop><x:a xmlns:x=""/></D:prop></D:propfind>`,
		"truncated":    `<D:propfind ` + dav + `><D:prop><D:getetag/>`,
		"skip broken":  `<D:propfind ` + dav + `><x:other xmlns:x="urn:x"><x:a></D:propfind>`,
	} {
		if _, err := parsePropfind([]byte(body)); err == nil {
			t.Errorf("propfind %s: no error", name)
		}
	}
	for name, body := range map[string]string{
		"not propertyupdate": `<D:propfind ` + dav + `/>`,
		"set of nothing":     `<D:propertyupdate ` + dav + `><D:set><D:prop/></D:set></D:propertyupdate>`,
		"no set or remove":   `<D:propertyupdate ` + dav + `><x:y xmlns:x="urn:x"/></D:propertyupdate>`,
		"value broken":       `<D:propertyupdate ` + dav + `><D:set><D:prop><x:a xmlns:x="urn:x"><b xmlns:p=""/></x:a></D:prop></D:set></D:propertyupdate>`,
		"remove broken":      `<D:propertyupdate ` + dav + `><D:remove><D:prop><x:a xmlns:x="urn:x"><b></x:a></D:prop></D:remove></D:propertyupdate>`,
		"prop broken":        `<D:propertyupdate ` + dav + `><D:set><x:q xmlns:x="urn:x"><b></x:q></D:set></D:propertyupdate>`,
	} {
		if _, err := parsePropertyupdate([]byte(body)); err == nil {
			t.Errorf("propertyupdate %s: no error", name)
		}
	}
	for name, body := range map[string]string{
		"not lockinfo":  `<D:propfind ` + dav + `/>`,
		"no type":       `<D:lockinfo ` + dav + `><D:lockscope><D:exclusive/></D:lockscope></D:lockinfo>`,
		"no scope":      `<D:lockinfo ` + dav + `><D:locktype><D:write/></D:locktype></D:lockinfo>`,
		"owner broken":  `<D:lockinfo ` + dav + `><D:owner><a xmlns:p=""/></D:owner></D:lockinfo>`,
		"scope broken":  `<D:lockinfo ` + dav + `><D:lockscope><D:exclusive><b></D:lockscope></D:lockinfo>`,
		"other broken":  `<D:lockinfo ` + dav + `><x:o xmlns:x="urn:x"><b></x:o></D:lockinfo>`,
		"dav other bad": `<D:lockinfo ` + dav + `><D:other><b></D:other></D:lockinfo>`,
		"type broken":   `<D:lockinfo ` + dav + `><D:locktype><D:write><b></D:locktype></D:lockinfo>`,
		"ascii charset": `<?xml version="1.0" encoding="us-ascii"?><D:lockinfo ` + dav + `/>`,
	} {
		if _, err := parseLockInfo([]byte(body)); err == nil {
			t.Errorf("lockinfo %s: no error", name)
		}
	}
}

// openFailFS is a MemFS whose OpenFile of one name fails.
type openFailFS struct {
	*MemFS
	bad string
}

func (fs *openFailFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (File, error) {
	if name == fs.bad {
		return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrPermission}
	}
	return fs.MemFS.OpenFile(ctx, name, flag, perm)
}

// TestCopyTreeFailures checks that each step of a copy that fails ends it
// with that step's error.
func TestCopyTreeFailures(t *testing.T) {
	ctx := context.Background()
	mem := NewMemFS()
	if err := mem.Mkdir(ctx, "/src", 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := mem.OpenFile(ctx, "/src/f", os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte("data"))
	_ = f.Close()
	dirInfo, _ := mem.Stat(ctx, "/src")
	fileInfo, _ := mem.Stat(ctx, "/src/f")

	h := &Handler{FileSystem: mem}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := h.copyTree(cancelled, "/src", "/a", dirInfo, infiniteDepth); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	if err := h.copyTree(ctx, "/src", "/no/a", dirInfo, infiniteDepth); !os.IsNotExist(err) {
		t.Fatalf("Mkdir without a parent: %v", err)
	}
	if err := h.copyTree(ctx, "/src/f", "/src/f", fileInfo, 0); !os.IsExist(err) {
		t.Fatalf("file onto an existing one: %v", err)
	}
	for _, bad := range []string{"/src", "/src/f"} {
		h := &Handler{FileSystem: &openFailFS{MemFS: mem, bad: bad}}
		info := dirInfo
		src, dst := "/src", "/copy-"+filepath.Base(bad)
		if bad == "/src/f" {
			info, src = fileInfo, bad
		}
		if err := h.copyTree(ctx, src, dst, info, infiniteDepth); !errors.Is(err, os.ErrPermission) {
			t.Fatalf("open of %s failing: %v", bad, err)
		}
	}
}

func TestParseWin32Time(t *testing.T) {
	for _, v := range []string{
		"Mon, 30 Nov 2026 20:44:56 GMT",
		" Mon, 30 Nov 2026 20:44:56 +0100 ",
		"2026-11-30T20:44:56.123Z",
	} {
		if _, ok := parseWin32Time(v); !ok {
			t.Errorf("%q not parsed", v)
		}
	}
	if _, ok := parseWin32Time("yesterday"); ok {
		t.Error("yesterday parsed")
	}
}

// TestListingEdges checks the HTML listing of a collection answered to HEAD,
// and a member whose name holds a colon, which must not read as a scheme.
func TestListingEdges(t *testing.T) {
	c, _ := setup(t)
	c.expect(201, "MKCOL", "/d", nil, "")
	c.expect(201, "PUT", "/d/a:b", nil, "x")
	resp, body := c.expect(200, "HEAD", "/d", nil, "")
	if body != "" || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/html") {
		t.Fatalf("HEAD: %q %v", body, resp.Header)
	}
	if _, body := c.expect(200, "GET", "/d/", nil, ""); !strings.Contains(body, `href="./a:b"`) {
		t.Fatalf("GET: %s", body)
	}
}
