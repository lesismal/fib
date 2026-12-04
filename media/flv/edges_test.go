package flv

import (
	"testing"

	"github.com/lesismal/fib/media/av"
)

func TestEncoderNoAudioTrack(t *testing.T) {
	// Without an audio track, a packet of track -1 is not taken for one.
	e := NewEncoder(EncoderConfig{})
	e.SetTracks([]*av.Track{{Codec: av.CodecH264, Config: []byte{1, 0x42, 0, 0x1e, 0xff, 0xe0, 0}}})
	if b, typ, err := e.AppendPacket([]byte{9}, &av.Packet{Track: -1, Data: []byte{1}}); typ != 0 || err != nil || len(b) != 1 {
		t.Fatal(b, typ, err)
	}
}

func TestEnhancedH264Tag(t *testing.T) {
	// H.264 may be written with the enhanced header too.
	b, err := AppendVideoTag(nil, &VideoTag{Enhanced: true, Codec: av.CodecH264, FrameType: FrameKey,
		PacketType: PacketCodedFrames, CTS: 40, Data: []byte{0, 0, 0, 1, 0x65}})
	if err != nil {
		t.Fatal(err)
	}
	v, err := ParseVideoTag(b)
	if err != nil || v.Codec != av.CodecH264 || v.FourCC != FourCCAVC || v.CTS != 40 || len(v.Data) != 5 {
		t.Fatalf("%+v %v", v, err)
	}
}
