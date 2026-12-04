package metainfo

import (
	"context"
	"crypto/sha1"
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
)

// hookFS is a MapFS whose Open, Stat and ReadDir first call hook, which
// may fail them, and whose files and entries may be altered.
type hookFS struct {
	fstest.MapFS
	hook     func(op, name string) error
	size     func(name string, size int64) int64 // Stat's size
	badRead  string                              // a file whose reads fail
	badEntry string                              // an entry whose Info fails
}

var errHook = errors.New("hook failed")

func (h *hookFS) call(op, name string) error {
	if h.hook == nil {
		return nil
	}
	return h.hook(op, name)
}

func (h *hookFS) Open(name string) (fs.File, error) {
	if err := h.call("open", name); err != nil {
		return nil, err
	}
	f, err := h.MapFS.Open(name)
	if err != nil || name != h.badRead {
		return f, err
	}
	return badReadFile{f}, nil
}

func (h *hookFS) Stat(name string) (fs.FileInfo, error) {
	if err := h.call("stat", name); err != nil {
		return nil, err
	}
	fi, err := h.MapFS.Stat(name)
	if err != nil || h.size == nil {
		return fi, err
	}
	return sizedInfo{fi, h.size(name, fi.Size())}, nil
}

func (h *hookFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if err := h.call("readdir", name); err != nil {
		return nil, err
	}
	des, err := h.MapFS.ReadDir(name)
	for i, de := range des {
		if path.Join(name, de.Name()) == h.badEntry {
			des[i] = badInfoEntry{de}
		}
	}
	return des, err
}

type badReadFile struct{ fs.File }

func (badReadFile) Read([]byte) (int, error) { return 0, errHook }

type sizedInfo struct {
	fs.FileInfo
	size int64
}

func (s sizedInfo) Size() int64 { return s.size }

type badInfoEntry struct{ fs.DirEntry }

func (badInfoEntry) Info() (fs.FileInfo, error) { return nil, errHook }

func TestBuildErrors(t *testing.T) {
	data := fstest.MapFS{
		"d/a":       {Data: []byte("abc")},
		"e/z":       {Data: nil},
		"one":       {Data: []byte("abc")},
		"pipe":      {Mode: fs.ModeNamedPipe},
		"empty":     {Mode: fs.ModeDir},
		"nul/a":     {Data: []byte("abc")},
		"nul/b\x00": {Data: []byte("abc")},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cases := []struct {
		name string
		b    Builder
		fsys fs.FS
		root string
		ctx  context.Context
		want error // nil: any error
	}{
		{"unknown version", Builder{Version: 7}, data, "d", nil, nil},
		{"invalid name", Builder{Name: ".."}, data, "d", nil, nil},
		{"missing root", Builder{}, data, "nope", nil, fs.ErrNotExist},
		{"no data", Builder{}, data, "e", nil, nil},
		{"bad piece length", Builder{PieceLength: 1000}, data, "d", nil, nil},
		{"pipe root", Builder{}, data, "pipe", nil, nil},
		{"empty dir", Builder{}, data, "empty", nil, nil},
		{"invalid path", Builder{Version: V1}, data, "nul", nil, nil},
		{"read dir fails", Builder{}, &hookFS{MapFS: data, hook: func(op, name string) error {
			if op == "readdir" {
				return errHook
			}
			return nil
		}}, "d", nil, errHook},
		{"cancel while listing", Builder{}, &hookFS{MapFS: data, hook: func(op, name string) error {
			if op == "stat" {
				cancel()
			}
			return nil
		}}, "d", ctx, context.Canceled},
		{"entry info fails", Builder{}, &hookFS{MapFS: data, badEntry: "d/a"}, "d", nil, errHook},
		{"open fails", Builder{}, &hookFS{MapFS: data, hook: func(op, name string) error {
			if op == "open" && name == "one" {
				return errHook
			}
			return nil
		}}, "one", nil, errHook},
		{"read fails", Builder{}, &hookFS{MapFS: data, badRead: "one"}, "one", nil, errHook},
		{"grew", Builder{}, &hookFS{MapFS: data, size: func(_ string, n int64) int64 { return n - 1 }}, "one", nil, nil},
		{"shrank", Builder{}, &hookFS{MapFS: data, size: func(_ string, n int64) int64 { return n + 1 }}, "one", nil, nil},
	}
	for _, c := range cases {
		cctx := c.ctx
		if cctx == nil {
			cctx = context.Background()
		}
		_, err := c.b.BuildContext(cctx, c.fsys, c.root)
		if err == nil {
			t.Errorf("%s: built", c.name)
			continue
		}
		if c.want != nil && !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}

	// A single file whose listing cancels the context stops before reading.
	cctx, ccancel := context.WithCancel(context.Background())
	defer ccancel()
	stop := &hookFS{MapFS: data, hook: func(op, name string) error {
		if op == "stat" {
			ccancel()
		}
		return nil
	}}
	if _, err := (&Builder{}).BuildContext(cctx, stop, "one"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancel before reading: %v", err)
	}

	if _, err := (&Builder{}).BuildPath(filepath.Join(t.TempDir(), "nope")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("BuildPath of a missing file: %v", err)
	}

	if got := (&v1Hasher{pl: BlockSize, h: sha1.New()}).finish(); got == nil || len(got) != 0 {
		t.Errorf("finish of nothing: %v", got)
	}
}

func TestBuildSymlinks(t *testing.T) {
	fsys := fstest.MapFS{
		"d/a":      {Data: []byte("abc")},
		"d/sub/b":  {Data: []byte("de")},
		"d/flink":  {Mode: fs.ModeSymlink, Data: []byte("a")},
		"d/dlink":  {Mode: fs.ModeSymlink, Data: []byte("sub")},
		"d/broken": {Mode: fs.ModeSymlink, Data: []byte("nope")},
		"d/pipe":   {Mode: fs.ModeNamedPipe},
	}
	mi, err := (&Builder{Version: V1}).Build(fsys, "d")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, f := range mi.Info.FileList() {
		got = append(got, strings.Join(f.Path, "/"))
	}
	if strings.Join(got, ",") != "a,flink,sub/b" {
		t.Fatalf("files %v", got)
	}
	if mi.Info.FileList()[1].Length != 3 {
		t.Fatalf("link length %d", mi.Info.FileList()[1].Length)
	}
}

func TestFileTreeEdges(t *testing.T) {
	var ft FileTree
	if err := ft.Add(nil, TreeFile{}); err == nil {
		t.Error("empty path added")
	}
	if err := ft.Add([]string{"a"}, TreeFile{Length: 1}); err != nil {
		t.Fatal(err)
	}
	if err := ft.Add([]string{"a", "b"}, TreeFile{}); err == nil {
		t.Error("added below a file")
	}
	if err := ft.Add([]string{"a"}, TreeFile{}); err == nil {
		t.Error("added twice")
	}
	if err := ft.Add([]string{"c"}, TreeFile{}); err != nil {
		t.Fatal(err)
	}
	n := 0
	ft.Walk(func([]string, *TreeFile) bool { n++; return false })
	if n != 1 {
		t.Errorf("Walk went on after false: %d", n)
	}

	for name, tree := range map[string]*FileTree{
		"empty name":        {Dir: map[string]*FileTree{"": {File: &TreeFile{}}}},
		"nested empty name": {Dir: map[string]*FileTree{"x": {Dir: map[string]*FileTree{"": {File: &TreeFile{}}}}}},
	} {
		if _, err := tree.MarshalBencode(); err == nil {
			t.Errorf("%s: encoded", name)
		}
	}

	for _, s := range []string{"d", "i1e", "d0:i1ee", "d0:dee"} {
		var ft FileTree
		if err := ft.UnmarshalBencode([]byte(s)); err == nil {
			t.Errorf("%q: decoded", s)
		}
	}
	var withAttr FileTree
	if err := withAttr.UnmarshalBencode([]byte("d0:d4:attr1:x6:lengthi0eee")); err != nil || withAttr.File == nil || withAttr.File.Attr != "x" {
		t.Errorf("attr: %+v %v", withAttr, err)
	}
}

func TestParseHashErrors(t *testing.T) {
	for _, s := range []string{strings.Repeat("g", 40), strings.Repeat("1", 32), "ab"} {
		if _, err := ParseInfoHash(s); err == nil {
			t.Errorf("%q parsed", s)
		}
	}
	for _, s := range []string{"ab", strings.Repeat("g", 64)} {
		if _, err := ParseInfoHashV2(s); err == nil {
			t.Errorf("%q parsed", s)
		}
	}
	if PadHash(-1) != ([32]byte{}) || PadHash(1000) != ([32]byte{}) {
		t.Error("PadHash out of range")
	}
	if _, err := LayerHashes(make([]byte, 5)); err == nil {
		t.Error("LayerHashes of 5 bytes")
	}
	if _, err := LayerRoot(make([]byte, 5), BlockSize); err == nil {
		t.Error("LayerRoot of 5 bytes")
	}
}

func TestMagnetErrors(t *testing.T) {
	for _, s := range []string{
		"magnet:?\x7f",
		"magnet:?xt=%zz",
		"magnet:?xt=urn:btmh:1220abc",
	} {
		if _, err := ParseMagnet(s); err == nil {
			t.Errorf("%q parsed", s)
		}
	}
	if !(&Magnet{}).Selected(5) {
		t.Error("nil Select does not select all")
	}
}

// root32 is a pieces root for crafted file trees.
var root32 = strings.Repeat("r", 32)

func treeFile(n int) string {
	return "d0:d6:lengthi" + strconv.Itoa(n) + "e11:pieces root32:" + root32 + "ee"
}

func TestParseInfoMore(t *testing.T) {
	p20 := "20:" + strings.Repeat("x", 20)
	pl := "12:piece lengthi16384e"
	v2 := "12:meta versioni2e"
	cases := map[string]string{
		"pieces not hashes": "d6:lengthi10e4:name1:a12:piece lengthi16e6:pieces3:abce",
		"empty files":       "d5:filesle4:name1:a12:piece lengthi16e6:pieces" + p20 + "e",
		"pieces wrong type": "d6:lengthi10e4:name1:a12:piece lengthi16e6:piecesi1ee",
		"tree is a file":    "d9:file tree" + "d0:d6:lengthi0eee" + v2 + "4:name1:a" + pl + "e",
		"empty tree":        "d9:file treede" + v2 + "4:name1:a" + pl + "e",
		"tree bad path":     "d9:file treed2:.." + treeFile(1) + "e" + v2 + "4:name1:a" + pl + "e",
		"tree too long": "d9:file treed1:a" + treeFile(1<<60) + "1:b" + treeFile(1) + "e" +
			v2 + "4:name1:a" + pl + "e",
		// Hybrid: two v1 files without padding, the second not aligned.
		"hybrid unaligned": "d9:file treed1:a" + treeFile(1) + "1:b" + treeFile(1) + "e" +
			"5:filesld6:lengthi1e4:pathl1:aeed6:lengthi1e4:pathl1:beee" +
			v2 + "4:name1:n" + pl + "6:pieces" + p20 + "e",
		// Hybrid: v2 has a file v1 lacks.
		"hybrid fewer v1": "d9:file treed1:a" + treeFile(1) + "1:b" + treeFile(1) + "e" +
			"5:filesld6:lengthi1e4:pathl1:aeee" +
			v2 + "4:name1:n" + pl + "6:pieces" + p20 + "e",
		// Hybrid: v1 path deeper than v2's.
		"hybrid paths differ": "d9:file treed1:a" + treeFile(1) + "1:b" + treeFile(1) + "e" +
			"5:filesld6:lengthi1e4:pathl1:a1:beed6:lengthi1e4:pathl1:beee" +
			v2 + "4:name1:n" + pl + "6:pieces" + p20 + "e",
	}
	for name, s := range cases {
		if _, err := ParseInfo([]byte(s)); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}

	// Info's own Marshal/Unmarshal.
	ok := "d6:lengthi10e4:name1:a12:piece lengthi16e6:pieces" + p20 + "e"
	var in Info
	if err := in.UnmarshalBencode([]byte(ok)); err != nil {
		t.Fatal(err)
	}
	if b, err := in.MarshalBencode(); err != nil || string(b) != ok {
		t.Fatalf("%q %v", b, err)
	}
	if err := in.UnmarshalBencode([]byte("le")); err == nil {
		t.Error("Info from a list")
	}
	fresh := &Info{Name: "a", PieceLength: 16, Length: 0}
	b, err := fresh.MarshalBencode()
	if err != nil || !strings.Contains(string(b), "6:pieces0:") {
		t.Fatalf("%q %v", b, err)
	}

	// SetInfo of an info that does not encode, or does not parse.
	var mi MetaInfo
	bad := &Info{Name: "a", PieceLength: BlockSize, MetaVersion: 2,
		FileTree: &FileTree{Dir: map[string]*FileTree{"": {File: &TreeFile{}}}}}
	if err := mi.SetInfo(bad); err == nil {
		t.Error("SetInfo of a tree with an empty name")
	}
	if err := mi.SetInfo(&Info{Name: "a"}); err == nil {
		t.Error("SetInfo of an info without a piece length")
	}
	if _, err := Parse([]byte("d4:infod4:name0:ee")); err == nil {
		t.Error("Parse of a bad info")
	}
}

func TestNestedPathsAndPadPiece(t *testing.T) {
	fsys := fstest.MapFS{
		"r/a/b/c": {Data: []byte("abc")},
		"r/x":     {Data: []byte("x")},
	}
	if _, err := (&Builder{}).Build(fsys, "r"); err != nil {
		t.Fatal(err)
	}

	// A hybrid torrent whose padding spans a whole piece: that piece holds
	// no file data for v2.
	p60 := "60:" + strings.Repeat("x", 60)
	raw := "d9:file treed1:a" + treeFile(1) + "1:b" + treeFile(1) + "e" +
		"5:filesld6:lengthi1e4:pathl1:aeed4:attr1:p6:lengthi32767e4:pathl4:.pad1:peed6:lengthi1e4:pathl1:beee" +
		"12:meta versioni2e4:name1:n12:piece lengthi16384e6:pieces" + p60 + "e"
	info, err := ParseInfo([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if err := info.VerifyPieceV2(1, make([]byte, BlockSize), nil); err == nil || errors.Is(err, ErrPieceHash) {
		t.Errorf("pad piece: %v", err)
	}
}

func TestVerifyEdges(t *testing.T) {
	fsys := fstest.MapFS{"big": {Data: content(9, 3*BlockSize)}}
	mi, err := (&Builder{Version: V2, PieceLength: BlockSize}).Build(fsys, "big")
	if err != nil {
		t.Fatal(err)
	}
	info := mi.Info
	if err := info.VerifyPieceV1(0, nil); err == nil {
		t.Error("v1 check of a v2 torrent")
	}
	for _, i := range []int{-1, info.PieceCount()} {
		if err := info.VerifyPieceV2(i, nil, mi.PieceLayers); err == nil {
			t.Errorf("v2 piece %d", i)
		}
	}
	if err := info.VerifyPieceV2(0, make([]byte, 10), mi.PieceLayers); !errors.Is(err, ErrPieceHash) {
		t.Errorf("short data: %v", err)
	}
	root := info.FileList()[0].PiecesRoot
	short := PieceLayers{root: mi.PieceLayers[root][:32]}
	if err := info.VerifyPieceV2(2, fsys["big"].Data[2*BlockSize:], short); !errors.Is(err, ErrNoPieceLayer) {
		t.Errorf("short layer: %v", err)
	}
	if _, err := info.ValidatePieceLayers(short); err == nil {
		t.Error("short layer validated")
	}

	v1, err := (&Builder{Version: V1}).Build(fsys, "big")
	if err != nil {
		t.Fatal(err)
	}
	if err := v1.Info.VerifyPieceV1(v1.Info.PieceCount(), nil); err == nil {
		t.Error("v1 piece out of range")
	}
	if err := v1.Info.VerifyPieceV2(0, nil, nil); err == nil {
		t.Error("v2 check of a v1 torrent")
	}
}

func TestLoadAndMisc(t *testing.T) {
	dir := t.TempDir()
	if _, err := Load(filepath.Join(dir, "nope")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Load of a missing file: %v", err)
	}
	if _, err := Load(dir); err == nil {
		t.Error("Load of a directory")
	}
	var u URLList
	if err := u.UnmarshalBencode([]byte("x")); err != nil || u != nil {
		t.Errorf("URLList of junk: %v %v", u, err)
	}
	if s := (Node{Host: "::1", Port: 6881}).String(); s != "[::1]:6881" {
		t.Errorf("Node.String %q", s)
	}
}
