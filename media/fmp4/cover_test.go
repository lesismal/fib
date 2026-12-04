package fmp4

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/codec/aac"
)

// TestParseShortBoxes reads init segments and fragments whose boxes are
// cut short: a trex, a tkhd, an stsd's entry, an mfhd, and a trun before
// its count, its data offset and its first sample's flags.
func TestParseShortBoxes(t *testing.T) {
	full := func(b []byte, typ string, flags uint32, payload ...byte) []byte {
		b, at := beginFull(b, typ, 0, flags)
		b = append(b, payload...)
		return end(b, at)
	}
	moov := func(fill func([]byte) []byte) []byte {
		b, at := begin(nil, "moov")
		return end(fill(b), at)
	}
	for name, b := range map[string][]byte{
		"short trex": moov(func(b []byte) []byte {
			b = trak(b, 1, 0, 1000, "zzzz", nil)
			b, mvex := begin(b, "mvex")
			b = full(b, "trex", 0, 0, 0, 0, 1)
			return end(b, mvex)
		}),
		"short tkhd": moov(func(b []byte) []byte {
			b, tr := begin(b, "trak")
			b = full(b, "tkhd", 0)
			return end(b, tr)
		}),
		"bad sample entry": moov(func(b []byte) []byte {
			b, tr := begin(b, "trak")
			b = full(b, "tkhd", 0, make([]byte, 12)...)
			b, mdia := begin(b, "mdia")
			b = full(b, "mdhd", 0, make([]byte, 12)...)
			b, minf := begin(b, "minf")
			b, stbl := begin(b, "stbl")
			b = full(b, "stsd", 0, 0, 0, 0, 1, 0, 0, 0, 3)
			b = end(b, stbl)
			b = end(b, minf)
			b = end(b, mdia)
			return end(b, tr)
		}),
	} {
		if _, err := ParseInit(b); !errors.Is(err, ErrMalformed) {
			t.Fatalf("%s: %v", name, err)
		}
	}

	init, err := ParseInit(mustInit(t, []*av.Track{aacTrack(t, 48000)}))
	if err != nil {
		t.Fatal(err)
	}
	moof := func(fill func([]byte) []byte) []byte {
		b, at := begin(nil, "moof")
		return end(fill(b), at)
	}
	run := func(flags uint32, payload ...byte) []byte {
		return moof(func(b []byte) []byte {
			b, traf := begin(b, "traf")
			b = full(b, "tfhd", 0, 0, 0, 0, 1)
			b = full(b, "trun", flags, payload...)
			return end(b, traf)
		})
	}
	for name, f := range map[string][]byte{
		"short mfhd":           moof(func(b []byte) []byte { return full(b, "mfhd", 0) }),
		"trun without count":   run(0),
		"trun without offset":  run(0x01, 0, 0, 0, 1),
		"trun without flags":   run(0x04, 0, 0, 0, 1),
		"trun without either":  run(0x05, 0, 0, 0, 1, 0, 0, 0, 0),
		"trun short of fields": run(0x100, 0, 0, 0, 1),
	} {
		if _, _, _, err := init.ParseFragment(f); !errors.Is(err, ErrMalformed) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// TestShortAudioEntry reads mp4a and Opus entries too short for their
// fields: the codec is unknown.
func TestShortAudioEntry(t *testing.T) {
	for _, typ := range []BoxType{{'m', 'p', '4', 'a'}, {'O', 'p', 'u', 's'}} {
		if got := ParseSampleEntry(Box{Type: typ, Data: make([]byte, 27)}); got.Codec != av.CodecUnknown || got.SampleRate != 0 {
			t.Fatalf("%s: %+v", typ, got)
		}
	}
}

// TestInitChannels writes the init segments of an AAC track whose config
// and track give no channels, and an Opus track without a head of channels
// Opus does not map without one: both are written as stereo.
func TestInitChannels(t *testing.T) {
	c := aac.Config{ObjectType: aac.ObjectTypeLC, SampleRate: 48000}
	asc, err := c.Append(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, track := range []*av.Track{
		{Codec: av.CodecAAC, Config: asc},
		{Codec: av.CodecOpus, Channels: 6},
		{Codec: av.CodecOpus},
	} {
		init, err := ParseInit(mustInit(t, []*av.Track{track}))
		if err != nil {
			t.Fatal(err)
		}
		if got := init.Tracks[0].Track; got.Channels != 2 || got.SampleRate != 48000 {
			t.Fatalf("%v: %+v", track.Codec, got)
		}
	}
}

// TestWriterSubTick writes two samples less than a tick apart: the first
// takes the track's default duration rather than none.
func TestWriterSubTick(t *testing.T) {
	w, err := NewWriter([]*av.Track{aacTrack(t, 48000)})
	if err != nil {
		t.Fatal(err)
	}
	init, err := ParseInit(w.Init())
	if err != nil {
		t.Fatal(err)
	}
	w.WritePacket(&av.Packet{DTS: 0, Keyframe: true, Data: []byte("a")})
	w.WritePacket(&av.Packet{DTS: 10 * time.Nanosecond, Keyframe: true, Data: []byte("b")})
	f, _ := w.Flush(nil, nil)
	d, err := init.ParseFragmentDurations(f)
	if err != nil || len(d[0]) != 2 || d[0][0] != 1024 {
		t.Fatal(d, err)
	}
}

// TestFragmentSize appends a fragment whose samples add up to more than
// 32-bit sizes hold, each sample sharing one buffer: ErrFragmentSize, and
// dst as it was.
func TestFragmentSize(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("4 GiB of samples do not add up in an int")
	}
	data := make([]byte, 1<<20)
	samples := make([]Sample, 4096)
	for i := range samples {
		samples[i] = Sample{Duration: 1, Data: data}
	}
	f := Fragment{Sequence: 1, Tracks: []TrackFragment{{TrackID: 1, Samples: samples}}}
	dst := []byte("prefix")
	b, err := f.Append(dst)
	if !errors.Is(err, ErrFragmentSize) || string(b) != "prefix" {
		t.Fatal(len(b), err)
	}

	// A Writer that never flushes loses its samples, and appends nothing.
	w, err := NewWriter([]*av.Track{aacTrack(t, 48000)})
	if err != nil {
		t.Fatal(err)
	}
	for i := range samples {
		w.WritePacket(&av.Packet{DTS: time.Duration(i) * 20 * time.Millisecond, Keyframe: true, Data: data})
	}
	if b, ok := w.Flush(dst, nil); ok || string(b) != "prefix" || w.Buffered() != 0 {
		t.Fatal(len(b), ok, w.Buffered())
	}
}
