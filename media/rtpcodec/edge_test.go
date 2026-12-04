package rtpcodec

import (
	"bytes"
	"errors"
	"testing"

	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/internal/bitio"
	"github.com/lesismal/fib/webrtc/rtp"
	"github.com/lesismal/fib/webrtc/sdp"
)

func TestOpusMonoParam(t *testing.T) {
	sd, err := sdp.ParseString("v=0\r\no=- 0 0 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\nm=audio 0 RTP/AVP 111\r\n" +
		"a=rtpmap:111 opus/48000/2\r\na=fmtp:111 sprop-stereo=0\r\n")
	if err != nil {
		t.Fatal(err)
	}
	f, err := ParseMedia(sd.Media[0])
	if err != nil {
		t.Fatal(err)
	}
	if f.Track.Codec != av.CodecOpus || f.Track.Channels != 1 {
		t.Fatalf("%+v", f.Track)
	}
}

func TestParameterSetConfigErrors(t *testing.T) {
	sets := parameterSets(t, "../codec/h264/testdata/h264_base_360.ps")
	var tr av.Track
	// More SPSs than an avcC holds.
	many := make([][]byte, 32)
	for i := range many {
		many[i] = sets[0]
	}
	if setH264Config(&tr, many, sets[1:2]) {
		t.Fatal("32 SPSs taken")
	}
	if !setH264Config(&tr, sets[:1], sets[1:2]) || tr.Width == 0 {
		t.Fatal("valid sets refused")
	}

	hs := parameterSets(t, "../codec/h265/testdata/h265_main_720.ps")
	if len(hs) < 3 {
		t.Fatalf("%d sets", len(hs))
	}
	vps, sps, pps := hs[:1], hs[1:2], hs[2:3]
	if !setH265Config(&tr, vps, sps, pps) {
		t.Fatal("valid H.265 sets refused")
	}
	// A VPS that does not parse.
	if setH265Config(&tr, [][]byte{{0x40, 0x01}}, sps, pps) {
		t.Fatal("bad VPS taken")
	}
	// A PPS too long for its 16-bit size.
	big := append(bytes.Clone(pps[0]), make([]byte, 0x10000)...)
	if setH265Config(&tr, vps, sps, [][]byte{big}) {
		t.Fatal("oversized PPS taken")
	}
}

func TestH264ReorderBaselineNoVUI(t *testing.T) {
	// A Baseline SPS without VUI: no bitstream restriction, and no B-frames.
	sps := bitsOf(t,
		8, 0x67, 8, 66, 8, 0, 8, 30,
		1, 1, // seq_parameter_set_id 0
		1, 1, // log2_max_frame_num_minus4 0
		3, 3, // pic_order_cnt_type 2
		3, 2, // max_num_ref_frames 1
		1, 0, // gaps
		9, 20, // pic_width_in_mbs_minus1 19
		7, 15, // pic_height_in_map_units_minus1 14
		1, 1, // frame_mbs_only
		1, 1, // direct_8x8_inference
		1, 0, // frame_cropping
		1, 0, // vui_parameters_present
		1, 1) // stop bit
	if n, f := (h264Codec{}).reorder(sps); n != 0 || f != 0 {
		t.Fatal(n, f)
	}
}

func TestH264FUEmitError(t *testing.T) {
	fixtures(t)
	f := NewFormatOf(t, h264Fix.track, 96)
	p, err := NewPacketizer(f, PacketizerConfig{MTU: 300})
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stop")
	n := 0
	err = p.Packetize(h264Fix.aus[0], func(*rtp.Packet) error {
		n++
		if n == 2 { // the first FU-A of the IDR
			return stop
		}
		return nil
	})
	if err != stop {
		t.Fatal(err)
	}
}

func TestH265EmptyPayload(t *testing.T) {
	fixtures(t)
	d := mustDepacketizer(t, NewFormatOf(t, h265Fix.track, 96))
	if out, errs := feed(d, rtpPacket(96, 1, 0, true, nil)); len(out) != 0 || len(errs) != 0 {
		t.Fatal(out, errs)
	}
}

func TestStreamMuxConfigShort(t *testing.T) {
	// An ASC whose layerNr is cut off.
	r := bitio.NewReader([]byte{0x31, 0x90})
	if _, err := ascBits(&r); err != ErrLATM {
		t.Fatal(err)
	}
	// A StreamMuxConfig that ends inside frameLengthType.
	w := bitio.NewWriter(nil)
	for _, p := range [][2]int{{1, 0}, {1, 1}, {6, 0}, {4, 0}, {3, 0},
		{5, 2}, {4, 3}, {4, 2}, {1, 0}, {1, 0}, {1, 0}} {
		w.Bits(uint64(p[1]), p[0])
	}
	if _, err := parseStreamMuxConfig(w.Bytes()); err != ErrLATM {
		t.Fatal(err)
	}
	// One whose ASC has a reserved sampling frequency index.
	b := bitsOf(t, 1, 0, 1, 1, 6, 0, 4, 0, 3, 0,
		5, 2, 4, 13, 4, 1, 1, 0, 1, 0, 1, 0,
		3, 0, 8, 0xff, 1, 0, 1, 0)
	if _, err := parseStreamMuxConfig(b); err != ErrLATM {
		t.Fatal(err)
	}
}
