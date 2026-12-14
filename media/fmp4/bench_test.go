package fmp4

import (
	"testing"
	"time"

	"github.com/lesismal/fib/media/av"
)

// benchFrame is an AVCC access unit of n bytes: one NAL in a four-byte length
// prefix, as a track's packets carry.
func benchFrame(track, n int, key bool) *av.Packet {
	nal := make([]byte, n)
	nal[0] = 0x41
	if key {
		nal[0] = 0x65
	}
	data := append([]byte{byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}, nal...)
	return &av.Packet{Track: track, Keyframe: key, Data: data}
}

// BenchmarkWriterWritePacket measures what one frame of an fMP4 stream costs
// the writer when it is one fragment per frame, the low-latency shape: the
// sample's bookkeeping and the fragment's build.
func BenchmarkWriterWritePacket(b *testing.B) {
	w, err := NewWriter([]*av.Track{h264Track(b), aacTrack(b, 48000)})
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		pkt  *av.Packet
	}{
		{"video", benchFrame(0, 30000, true)},
		{"audio", benchFrame(1, 400, true)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dst := make([]byte, 0, 64<<10)
			b.SetBytes(int64(len(tc.pkt.Data)))
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				tc.pkt.DTS = time.Duration(i) * time.Millisecond
				tc.pkt.PTS = tc.pkt.DTS
				w.WritePacket(tc.pkt)
				dst, _ = w.Flush(dst[:0], nil)
			}
		})
	}
}
