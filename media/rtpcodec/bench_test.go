package rtpcodec

import (
	"testing"

	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/webrtc/rtp"
)

// avcC is a High-profile 720p AVCDecoderConfigurationRecord, with one SPS and
// one PPS.
var avcC = []byte{1, 0x64, 0x00, 0x28, 0xff, 0xe1, 0x00, 0x04, 0x67, 0x64, 0x00, 0x28,
	0x01, 0x00, 0x04, 0x68, 0xee, 0x3c, 0x80}

// benchFrame is an AVCC access unit of n bytes: one NAL in a four-byte length
// prefix, as a track's packets carry.
func benchFrame(n int, key bool) *av.Packet {
	nal := make([]byte, n)
	nal[0] = 0x41
	if key {
		nal[0] = 0x65
	}
	data := append([]byte{byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}, nal...)
	return &av.Packet{Track: 0, Data: data, Keyframe: key}
}

// BenchmarkPacketize measures what one video frame costs the RTP packetizer
// of an RTSP or WebRTC path: the fragmentation of a 30 KB access unit into
// 1200-byte packets, and the packetization of a 400-byte audio one.
func BenchmarkPacketize(b *testing.B) {
	for _, tc := range []struct {
		name  string
		codec av.CodecID
		frame int
		key   bool
	}{
		{"video", av.CodecH264, 30000, true},
		{"video-p", av.CodecH264, 30000, false},
		{"audio", av.CodecOpus, 400, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			f := &Format{PayloadType: 96, ClockRate: 90000, Track: &av.Track{Codec: tc.codec, Config: avcC}}
			p, err := NewPacketizer(f, PacketizerConfig{})
			if err != nil {
				b.Fatal(err)
			}
			if err := p.SetTrack(f.Track); err != nil {
				b.Fatal(err)
			}
			pkt := benchFrame(tc.frame, tc.key)
			emit := func(*rtp.Packet) error { return nil }
			b.SetBytes(int64(len(pkt.Data)))
			b.ReportAllocs()
			for b.Loop() {
				if err := p.Packetize(pkt, emit); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestPacketizeNoAlloc checks that packetizing a frame allocates nothing but
// the parameter sets a keyframe is sent with: the packet handed to emit and
// the payloads are the Packetizer's, reused frame after frame.
func TestPacketizeNoAlloc(t *testing.T) {
	f := &Format{PayloadType: 96, ClockRate: 90000, Track: &av.Track{Codec: av.CodecH264, Config: []byte{1, 0x64, 0x00, 0x28, 0xff, 0xe1, 0x00, 0x04, 0x67, 0x64, 0x00, 0x28, 0x01, 0x00, 0x04, 0x68, 0xee, 0x3c, 0x80}}}
	p, err := NewPacketizer(f, PacketizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.SetTrack(f.Track); err != nil {
		t.Fatal(err)
	}
	pkt := benchFrame(30000, false)
	emit := func(*rtp.Packet) error { return nil }
	if allocs := testing.AllocsPerRun(50, func() {
		if err := p.Packetize(pkt, emit); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("%v allocations per frame", allocs)
	}
}
