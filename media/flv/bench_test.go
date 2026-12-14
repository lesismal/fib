package flv

import (
	"testing"
	"time"

	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/codec/aac"
)

// avcC is a High-profile 720p AVCDecoderConfigurationRecord, with one SPS and
// one PPS, the kind a track carries.
var avcC = []byte{1, 0x64, 0x00, 0x28, 0xff, 0xe1, 0x00, 0x04, 0x67, 0x64, 0x00, 0x28,
	0x01, 0x00, 0x04, 0x68, 0xee, 0x3c, 0x80}

// benchTracks are an H.264 track and an AAC one, as a muxer takes them.
func benchTracks(tb testing.TB) []*av.Track {
	tb.Helper()
	ac := aac.Config{ObjectType: aac.ObjectTypeLC, SampleRate: 48000, ChannelConfig: 2}
	config, err := ac.Append(nil)
	if err != nil {
		tb.Fatal(err)
	}
	return []*av.Track{
		{Codec: av.CodecH264, Config: avcC},
		{Codec: av.CodecAAC, Config: config, SampleRate: 48000, Channels: 2},
	}
}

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

// BenchmarkMuxerAppendPacket measures what one frame of an FLV stream costs
// the muxer: a 30 KB video access unit and a 400-byte AAC packet.
func BenchmarkMuxerAppendPacket(b *testing.B) {
	m := NewMuxer(EncoderConfig{})
	if _, dropped := m.AppendHeader(nil, benchTracks(b)); len(dropped) != 0 {
		b.Fatalf("dropped tracks %v", dropped)
	}
	for _, tc := range []struct {
		name string
		pkt  *av.Packet
	}{
		{"video", benchFrame(0, 30000, false)},
		{"audio", benchFrame(1, 400, true)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dst := make([]byte, 0, 64<<10)
			b.SetBytes(int64(len(tc.pkt.Data)))
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				tc.pkt.DTS = time.Duration(i) * time.Millisecond
				tc.pkt.PTS = tc.pkt.DTS
				var err error
				dst, err = m.AppendPacket(dst[:0], tc.pkt)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
