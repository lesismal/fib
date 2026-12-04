package mp4

import (
	"bytes"
	"errors"
	"io"
	"math"
	"slices"
	"testing"
	"time"
)

// callReader fails its fail-th ReadAt call and every one after it.
type callReader struct {
	r     io.ReaderAt
	calls int
	fail  int
}

func (c *callReader) ReadAt(b []byte, off int64) (int, error) {
	if c.calls++; c.calls >= c.fail {
		return 0, errRead
	}
	return c.r.ReadAt(b, off)
}

// TestEveryReadFails fails each read Open and ReadTable make in turn, for
// files of every size table, with ctts and stss: each fails with the
// reader's error.
func TestEveryReadFails(t *testing.T) {
	for _, sizes := range [][2]int{{32, 32}, {16, 8}, {0, 4}} {
		v := variant{moovFirst: true, videoSizes: sizes[0], audioSizes: sizes[1], ctts: 1, stss: "list", perChunk: []int{4}}
		b := buildFile(v.tracks(t), true, false)
		failed := false
		for fail := 1; ; fail++ {
			r := &callReader{r: bytes.NewReader(b), fail: fail}
			f, err := Open(r, int64(len(b)))
			if err != nil {
				if !errors.Is(err, errRead) {
					t.Fatalf("%v: Open, read %d failing: %v", v, fail, err)
				}
				continue
			}
			failed = false
			for _, tr := range f.Tracks {
				if _, err := tr.ReadTable(r); err != nil {
					if !errors.Is(err, errRead) {
						t.Fatalf("%v: ReadTable, read %d failing: %v", v, fail, err)
					}
					failed = true
					break
				}
			}
			if !failed {
				break
			}
			if fail > 1000 {
				t.Fatal("reads do not end")
			}
		}
	}
}

// TestHeaders reads boxes of size 0, which run to the end of the file, and
// 64-bit sizes cut short or past what an int64 holds.
func TestHeaders(t *testing.T) {
	v := variant{videoSizes: 32, audioSizes: 32, ctts: 1, stss: "list", perChunk: []int{4}}
	b := buildFile(v.tracks(t), false, false)
	// The moov is last: a size of 0 is its size.
	at := bytes.LastIndex(b, []byte("moov")) - 4
	copy(b[at:], be32(0))
	if f, err := Open(bytes.NewReader(b), int64(len(b))); err != nil || f.MoovSize != int64(len(b)-at) {
		t.Fatal(err)
	}
	ftyp := box("ftyp", []byte("isom"), be32(512))
	for name, tail := range map[string][]byte{
		"short large size":      slices.Concat(be32(1), []byte("free"), be32(0)),
		"large size past int64": slices.Concat(be32(1), []byte("free"), be32(1<<31, 0)),
	} {
		b := slices.Concat(ftyp, tail)
		if _, err := Open(bytes.NewReader(b), int64(len(b))); !errors.Is(err, ErrNoMoov) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// TestMalformedBoxes reads files with an mvhd shorter than its version and
// flags, an edts holding a box besides its elst, and two stsd or two stts in
// a track.
func TestMalformedBoxes(t *testing.T) {
	v := variant{moovFirst: true, videoSizes: 32, audioSizes: 32, ctts: 1, stss: "list", perChunk: []int{4}}
	front := buildFile(v.tracks(t), true, false)
	open := func(b []byte) error {
		_, err := Open(bytes.NewReader(b), int64(len(b)))
		return err
	}
	if err := open(replaceBox(t, front, "mvhd", []byte{0, 0})); !errors.Is(err, ErrMalformed) {
		t.Fatalf("mvhd of 2 bytes: %v", err)
	}

	// An edts with a free box before its elst.
	elstAt := bytes.Index(front, []byte("elst")) - 4
	elst := front[elstAt : elstAt+int(be(front[elstAt:]))]
	b := replaceBox(t, front, "edts", slices.Concat(box("free"), elst))
	f, err := Open(bytes.NewReader(b), int64(len(b)))
	if err != nil || f.Tracks[0].Shift != -1024 {
		t.Fatal(err)
	}

	// The stss replaced by a second stsd, then by a second stts.
	payloadOf := func(typ string) []byte {
		at := bytes.Index(front, []byte(typ)) - 4
		return slices.Clone(front[at+8 : at+int(be(front[at:]))])
	}
	for _, typ := range []string{"stsd", "stts"} {
		b := replaceBox(t, front, "stss", payloadOf(typ))
		b = bytes.Replace(b, []byte("stss"), []byte(typ), 1)
		if err := open(b); !errors.Is(err, ErrMalformed) {
			t.Fatalf("two %s: %v", typ, err)
		}
	}
}

// TestRescale checks that rescale gives 0 for arguments out of its domain
// and saturates at limit.
func TestRescale(t *testing.T) {
	for _, c := range []struct{ a, b, c, want int64 }{
		{-1, 1, 1, 0},
		{1, -1, 1, 0},
		{1, 1, 0, 0},
		{3, 10, 4, 8},
		{math.MaxInt64, 1, 1, limit},
		{math.MaxInt64, math.MaxInt64, 1, limit},
	} {
		if got := rescale(c.a, c.b, c.c); got != c.want {
			t.Errorf("rescale(%d, %d, %d) = %d, want %d", c.a, c.b, c.c, got, c.want)
		}
	}
}

// TestTableReaderShort asks a table reader for more bytes than its table
// has left.
func TestTableReaderShort(t *testing.T) {
	rd := &tableReader{r: bytes.NewReader(make([]byte, 16)), buf: make([]byte, 8)}
	rd.reset(0, 6)
	if _, err := rd.next(4); err != nil {
		t.Fatal(err)
	}
	if _, err := rd.next(4); !errors.Is(err, ErrMalformed) {
		t.Fatal(err)
	}
}

// TestTablePanics checks that Sample and Keyframe panic out of range, and
// that IndexAt places a time in a run of samples of no duration at its
// last.
func TestTablePanics(t *testing.T) {
	v := variant{moovFirst: true, videoSizes: 32, audioSizes: 32, ctts: 1, stss: "list", perChunk: []int{4}}
	b := buildFile(v.tracks(t), true, false)
	// 10 samples of 512 ticks, then 47 of none.
	b = replaceBox(t, b, "stts", append(full(0, 0), be32(2, 10, 512, 47, 0)...))
	r := bytes.NewReader(b)
	f, err := Open(r, int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	video, err := f.Tracks[0].ReadTable(r)
	if err != nil {
		t.Fatal(err)
	}
	if i := video.IndexAt(time.Hour); i != 56 {
		t.Fatal(i)
	}
	audio, err := f.Tracks[1].ReadTable(r)
	if err != nil {
		t.Fatal(err)
	}
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s did not panic", name)
			}
		}()
		fn()
	}
	mustPanic("Sample(-1)", func() { video.Sample(-1) })
	mustPanic("Sample(Len)", func() { video.Sample(video.Len()) })
	mustPanic("Keyframe(-1) of all sync", func() { audio.Keyframe(-1) })
	mustPanic("Keyframe(Len) of all sync", func() { audio.Keyframe(audio.Len()) })
	if audio.Keyframe(3) != 3 {
		t.Fatal(audio.Keyframe(3))
	}
}
