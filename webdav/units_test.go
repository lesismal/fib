//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	stdhttp "net/http"
)

// memPut writes a file of a MemFS, with dead properties when props is set.
func memPut(t *testing.T, fs *MemFS, name, data string, props ...Property) {
	t.Helper()
	f, err := fs.OpenFile(context.Background(), name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	if len(props) > 0 {
		if err := f.(DeadPropsHolder).Patch([]Proppatch{{Props: props}}); err != nil {
			t.Fatal(err)
		}
	}
}

func prop(space, local, inner string) Property {
	return Property{XMLName: xml.Name{Space: space, Local: local}, InnerXML: []byte(inner)}
}

// TestSmallHelpers checks helpers whose edge cases no request reaches
// easily.
func TestSmallHelpers(t *testing.T) {
	if p := (&Handler{Prefix: "dav/"}).prefix(); p != "/dav" {
		t.Errorf("prefix %q", p)
	}
	if s := errStatus(&os.PathError{Op: "x", Path: "/a", Err: os.ErrExist}); s != stdhttp.StatusMethodNotAllowed {
		t.Errorf("errStatus(ErrExist) = %d", s)
	}
	// An os.FileInfo that is no ETager and has no inode gets an ETag of its
	// time and size alone.
	if e := etagOf(fakeInfo{size: 3}); strings.Contains(e, "-") || !strings.HasPrefix(e, `"`) {
		t.Errorf("etagOf = %s", e)
	}
	if _, ok := creationTime(fakeInfo{}); ok {
		t.Error("creationTime of an info without one")
	}
	if isLive(xml.Name{Space: nsDAV, Local: "nonesuch"}) {
		t.Error("DAV:nonesuch is live")
	}
	if got := (&walkError{err: errDisk}).Error(); got != errDisk.Error() {
		t.Errorf("walkError %q", got)
	}
	// A stream whose write failed sends nothing more.
	s := &msStream{err: errDisk, ms: newMultistatus()}
	if _, err := s.flush(); err != errDisk {
		t.Errorf("flush after a failure: %v", err)
	}
	s.close()

	var b bytes.Buffer
	writeProperty(&b, prop("", "plain", "v"), false)
	if b.String() != `<plain xmlns="">v</plain>` {
		t.Errorf("property without a namespace: %s", b.String())
	}

	for _, bad := range []string{"<a (<b>)", "<http://h/a> (<urn:x>) <http://h/b", "(Not Not <a>)", "(<a)", `(["e)`} {
		if _, err := parseIf(bad); err == nil {
			t.Errorf("parseIf(%q) accepted", bad)
		}
	}
}

func TestRangeProbeAndRecorder(t *testing.T) {
	p := &rangeProbe{size: 10}
	if off, err := p.Seek(4, io.SeekStart); err != nil || off != 4 {
		t.Fatalf("SeekStart: %d %v", off, err)
	}
	if off, err := p.Seek(2, io.SeekCurrent); err != nil || off != 6 {
		t.Fatalf("SeekCurrent: %d %v", off, err)
	}
	if off, err := p.Seek(-1, io.SeekEnd); err != nil || off != 9 {
		t.Fatalf("SeekEnd: %d %v", off, err)
	}
	if _, err := p.Seek(11, io.SeekStart); err == nil {
		t.Fatal("Seek past the end")
	}
	if _, err := p.Seek(-1, io.SeekStart); err == nil {
		t.Fatal("Seek before the start")
	}
	if _, err := p.Read(make([]byte, 1)); err != errProbe {
		t.Fatalf("Read: %v", err)
	}

	r := &recorder{header: stdhttp.Header{}}
	if _, err := r.Write([]byte("x")); err != nil || r.status != stdhttp.StatusOK {
		t.Fatalf("Write without a header: %d %v", r.status, err)
	}
	r.WriteHeader(stdhttp.StatusNotFound)
	if r.status != stdhttp.StatusOK || r.body.String() != "x" {
		t.Fatalf("recorder %d %q", r.status, r.body.String())
	}
}

func TestXMLEdges(t *testing.T) {
	// A foreign element with children of its own is skipped whole.
	pf, err := parsePropfind([]byte(`<D:propfind xmlns:D="DAV:"><x xmlns="urn:x"><y><z/></y></x><D:allprop/></D:propfind>`))
	if err != nil || !pf.allprop {
		t.Fatalf("propfind %+v %v", pf, err)
	}
	// Namespace declarations inside a value are not kept as attributes:
	// every element declares its own.
	patches, err := parsePropertyupdate([]byte(`<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop>` +
		`<p xmlns="urn:p"><q xmlns="urn:q" xmlns:r="urn:r" a="1"/></p></D:prop></D:set></D:propertyupdate>`))
	if err != nil || len(patches) != 1 || len(patches[0].Props) != 1 {
		t.Fatalf("propertyupdate %+v %v", patches, err)
	}
	if v := string(patches[0].Props[0].InnerXML); v != `<q xmlns="urn:q" a="1"></q>` {
		t.Fatalf("value %s", v)
	}
}

func TestMemFSOpenEdges(t *testing.T) {
	ctx := context.Background()
	fs := NewMemFS()
	memPut(t, fs, "/f", "data")
	if _, err := fs.OpenFile(ctx, "/f/x", os.O_RDONLY, 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("open below a file: %v", err)
	}
	f, err := fs.OpenFile(ctx, "/f", os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if info, _ := fs.Stat(ctx, "/f"); info.Size() != 0 {
		t.Fatalf("O_TRUNC left %d bytes", info.Size())
	}
}

func TestLiveAndDeadProps(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	mem := NewMemFS()
	memPut(t, mem, "/f", "x", prop("urn:b", "one", "1"), prop("urn:a", "two", "2"), prop("urn:a", "three", "3"))
	info, err := mem.Stat(ctx, "/f")
	if err != nil {
		t.Fatal(err)
	}
	h := &Handler{FileSystem: mem}
	for _, local := range []string{"nonesuch", "quota-used-bytes"} {
		if _, ok := h.liveProp(now, "/f", info, local); ok {
			t.Errorf("%s given", local)
		}
	}
	if _, ok := h.liveProp(now, "/f", fakeInfo{}, "creationdate"); ok {
		t.Error("creationdate of a resource without one")
	}
	// Two shared locks, one of them infinite, are listed in token order.
	ls := h.locks()
	var tokens []string
	for _, d := range []time.Duration{-1, time.Minute} {
		token, err := ls.Create(now, LockDetails{Root: "/f", Duration: d, Shared: true})
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, token)
	}
	inner, ok := h.liveProp(now, "/f", info, "lockdiscovery")
	if !ok || !bytes.Contains(inner, []byte("Infinite")) || !bytes.Contains(inner, []byte("Second-60")) {
		t.Fatalf("lockdiscovery %s", inner)
	}
	for _, token := range tokens {
		if !bytes.Contains(inner, []byte(token)) {
			t.Fatalf("lockdiscovery without %s: %s", token, inner)
		}
	}

	// allprop lists the dead properties by namespace, then by name.
	stats, err := h.propstats(ctx, now, "/f", info, propfind{allprop: true, dead: true})
	if err != nil {
		t.Fatal(err)
	}
	var dead []string
	for _, p := range stats[0].props {
		if p.XMLName.Space != nsDAV {
			dead = append(dead, p.XMLName.Space+" "+p.XMLName.Local)
		}
	}
	if strings.Join(dead, ",") != "urn:a three,urn:a two,urn:b one" {
		t.Fatalf("dead properties in the order %q", dead)
	}
	if _, err := h.deadProps(ctx, "/missing"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deadProps of a missing resource: %v", err)
	}
	if _, err := h.propstats(ctx, now, "/missing", info, propfind{dead: true}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("propstats of a missing resource: %v", err)
	}

	dir, err := NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	hd := &Handler{FileSystem: dir}
	if _, ok := hd.liveProp(now, "/missing", info, "quota-available-bytes"); ok {
		t.Error("quota of a missing resource")
	}
	if _, _, err := dir.Quota(ctx, "/a\x00b"); err == nil {
		t.Error("quota of an invalid name")
	}
	if _, err := dir.deadProps("/a\x00b"); err == nil {
		t.Error("dead properties of an invalid name")
	}
}

func TestWalkerEdges(t *testing.T) {
	mem := NewMemFS()
	if err := mem.Mkdir(context.Background(), "/d", 0o755); err != nil {
		t.Fatal(err)
	}
	dirInfo := fakeInfo{name: "d", mode: os.ModeDir | 0o755}
	link := os.ModeSymlink | 0o777
	fs := &hookFS{FileSystem: mem,
		open: func(name string, _ int) (File, error) {
			switch name {
			case "/d":
				return &hookFile{readdir: listing(fakeInfo{name: "good", mode: link}, fakeInfo{name: "bad", mode: link})}, nil
			case "/d/good":
				return &hookFile{readdir: listing()}, nil
			case "/gone":
				return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrNotExist}
			}
			return nil, errPass
		},
		stat: func(name string) (os.FileInfo, error) {
			switch name {
			case "/d/good":
				return fakeInfo{name: "good", mode: os.ModeDir | 0o755}, nil
			case "/d/bad":
				return nil, &os.PathError{Op: "stat", Path: name, Err: os.ErrNotExist}
			}
			return nil, errPass
		},
	}
	h := &Handler{FileSystem: fs}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, _, err := h.newWalker("/d", dirInfo, 1).next(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("walk with a cancelled context: %v", err)
	}

	// A member that is a link is given as what it links to, and one whose
	// target is gone is left out.
	w := h.newWalker("/d", dirInfo, 1)
	var names []string
	for {
		name, _, ok, err := w.next(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		names = append(names, name)
	}
	w.close()
	if strings.Join(names, ",") != "/d,/d/good" {
		t.Fatalf("walked %q", names)
	}

	w = h.newWalker("/gone", dirInfo, 1)
	if _, _, _, err := w.next(context.Background()); err != nil {
		t.Fatal(err)
	}
	var we *walkError
	if _, _, _, err := w.next(context.Background()); !errors.As(err, &we) || we.name != "/gone" {
		t.Fatalf("walk into a collection that cannot be opened: %v", err)
	}

	// copyTree copies a member linking to a collection as an empty one.
	if err := h.copyTree(context.Background(), "/d", "/copy", dirInfo, infiniteDepth); err != nil {
		t.Fatal(err)
	}
	if info, err := mem.Stat(context.Background(), "/copy/good"); err != nil || !info.IsDir() {
		t.Fatalf("copy of the link: %v", err)
	}
	if _, err := mem.Stat(context.Background(), "/copy/bad"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("copy of the broken link: %v", err)
	}
}

func TestCopyEdges(t *testing.T) {
	ctx := context.Background()
	mem := NewMemFS()
	if err := mem.Mkdir(ctx, "/e", 0o755); err != nil {
		t.Fatal(err)
	}
	memPut(t, mem, "/r", "data", prop("urn:x", "p", "1"))
	memPut(t, mem, "/c", "data")
	fileInfo, _ := mem.Stat(ctx, "/r")
	dirInfo, _ := mem.Stat(ctx, "/e")
	fs := &hookFS{FileSystem: mem, open: func(name string, flag int) (File, error) {
		switch {
		case name == "/e" || name == "/r" || name == "/c-copy":
			f, err := mem.OpenFile(ctx, name, flag, 0o644)
			if err != nil {
				return nil, err
			}
			switch name {
			case "/e":
				return badPropsFile{f}, nil
			case "/r":
				return &hookFile{File: f, read: func([]byte) (int, error) { return 0, errDisk }}, nil
			}
			return &hookFile{File: f, close: func() error { _ = f.Close(); return errDisk }}, nil
		}
		return nil, errPass
	}}
	h := &Handler{FileSystem: fs}
	if err := h.copyTree(ctx, "/e", "/e-copy", dirInfo, infiniteDepth); err != errDisk {
		t.Fatalf("copy of a collection whose properties cannot be read: %v", err)
	}
	if err := h.copyTree(ctx, "/r", "/r-copy", fileInfo, 0); err != errDisk {
		t.Fatalf("copy of a file that cannot be read: %v", err)
	}
	if err := h.copyTree(ctx, "/c", "/c-copy", fileInfo, 0); err != errDisk {
		t.Fatalf("copy whose close fails: %v", err)
	}

	src, err := mem.OpenFile(ctx, "/r", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	hm := &Handler{FileSystem: mem}
	if err := hm.copyDeadProps(ctx, src, nil, "/missing"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("properties onto a missing resource: %v", err)
	}
	if err := hm.copyDeadProps(ctx, src, &hookFile{}, ""); err != nil {
		t.Fatalf("properties onto a file that keeps none: %v", err)
	}
}

func TestAtomicEdges(t *testing.T) {
	ctx := context.Background()
	mem := NewMemFS()
	memPut(t, mem, "/a", "new")
	if err := mem.Mkdir(ctx, "/b", 0o755); err != nil {
		t.Fatal(err)
	}
	dirInfo, _ := mem.Stat(ctx, "/b")
	notExist := &os.PathError{Op: "open", Path: "x", Err: os.ErrNotExist}

	// Every temporary name taken.
	h := &Handler{FileSystem: &hookFS{FileSystem: mem, open: func(name string, _ int) (File, error) {
		if isTempMember(path.Base(name)) {
			return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrExist}
		}
		return nil, errPass
	}}}
	if _, _, err := h.createTemp(ctx, "/", 0o644); !errors.Is(err, os.ErrExist) {
		t.Fatalf("createTemp with every name taken: %v", err)
	}

	// What is there cannot be moved aside.
	h = &Handler{FileSystem: &hookFS{FileSystem: mem, rename: func(string, string) error { return errDisk }}}
	if err := h.replace(ctx, "/a", "/b", dirInfo); err != errDisk {
		t.Fatalf("replace that cannot move aside: %v", err)
	}
	// Nor be put back once the new one cannot take its place.
	h = &Handler{FileSystem: &hookFS{FileSystem: mem, rename: func(oldName, newName string) error {
		if newName == "/b" {
			return errDisk
		}
		return errPass
	}}}
	if err := h.replace(ctx, "/a", "/b", dirInfo); !errors.Is(err, errDisk) || !strings.Contains(err.Error(), "restoring") {
		t.Fatalf("replace that cannot restore: %v", err)
	}

	f, err := mem.OpenFile(ctx, "/a", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, c := range []struct {
		err  error
		want error
	}{{notExist, nil}, {errDisk, errDisk}} {
		h = &Handler{FileSystem: &hookFS{FileSystem: mem, open: func(name string, _ int) (File, error) {
			if name == "/old" {
				return nil, c.err
			}
			return nil, errPass
		}}}
		if err := h.keepState(ctx, "/old", fakeInfo{mode: 0o644}, f, "/a"); err != c.want {
			t.Fatalf("keepState with %v: %v", c.err, err)
		}
	}

	if err := readdirAll(&hookFile{readdir: func(int) ([]os.FileInfo, error) {
		return []os.FileInfo{fakeInfo{name: "x"}}, errDisk
	}}, func(os.FileInfo) error { return nil }); err != errDisk {
		t.Fatalf("readdirAll: %v", err)
	}
}

// TestDirSidecarFailures checks that Dir reports a sidecar property file
// it cannot read or write, and that moving one it cannot move drops it.
func TestDirSidecarFailures(t *testing.T) {
	root := t.TempDir()
	d, err := NewDir(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	write := func(rel, data string) {
		t.Helper()
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	exists := func(rel string) bool {
		_, err := os.Lstat(filepath.Join(root, filepath.FromSlash(rel)))
		return err == nil
	}
	props := map[xml.Name]Property{{Space: "urn:x", Local: "p"}: prop("urn:x", "p", "1")}
	set := []Proppatch{{Props: []Property{prop("urn:x", "p", "1")}}}

	// A sidecar that is a directory, with something in it.
	write(".davprops/dir/x", "")
	if _, err := d.readProps("dir"); err == nil {
		t.Error("read of a sidecar that is a directory")
	}
	if err := d.writeProps("dir", nil); err == nil {
		t.Error("removal of a sidecar that is a directory")
	}
	if err := d.writeProps("dir", props); err == nil {
		t.Error("write over a sidecar that is a directory")
	}
	if err := d.writeProps("none", nil); err != nil {
		t.Errorf("removal of no sidecar: %v", err)
	}

	write(".davprops/bad", "not json")
	if _, err := d.readProps("bad"); err == nil {
		t.Error("read of a corrupt sidecar")
	}
	if err := d.patchProps("bad", set); err == nil {
		t.Error("patch over a corrupt sidecar")
	}

	// No collection to hold the sidecar directory.
	if err := d.writeProps("nodir/f", props); err == nil {
		t.Error("write into a missing collection")
	}
	if err := d.patchProps("nodir/f", set); err == nil {
		t.Error("patch in a missing collection")
	}
	// The sidecar directory's name taken by a file.
	write("s/.davprops", "")
	if err := d.writeProps("s/f", props); err == nil {
		t.Error("write where the sidecar directory is a file")
	}

	// A sidecar that cannot be moved is dropped.
	write(".davprops/m1", "[]")
	d.moveProps("m1", "nodir/m1", false)
	if exists(".davprops/m1") {
		t.Error("the sidecar of m1 is left")
	}
	write(".davprops/m2", "[]")
	d.moveProps("m2", "dir", false)
	if exists(".davprops/m2") || !exists(".davprops/dir/x") {
		t.Error("the sidecar of m2 is left, or the one in its way gone")
	}
}
