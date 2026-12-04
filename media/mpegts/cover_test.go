package mpegts

import (
	"testing"

	"github.com/lesismal/fib/media/av"
)

// TestSectionAcrossPackets reads a PAT longer than a packet's payload,
// whose tail the next packet's pointer_field takes before an empty rest.
func TestSectionAcrossPackets(t *testing.T) {
	sec := []byte{0, 0xb0, 0, 0, 1, 0xc1, 0, 0}
	for range 50 {
		sec = append(sec, 0, 0, 0xe0, 0x10) // network PID entries
	}
	sec = append(sec, 0, 1, 0xf0, 0x20)
	sec = finishSectionRaw(sec)
	if len(sec) <= 183 || len(sec)-183 > 183 {
		t.Fatal(len(sec))
	}
	d := NewDemuxer(DemuxerConfig{})
	d.Write(tsPacket(pidPAT, true, 0, append([]byte{0}, sec[:183]...)))
	if d.pmtPID != -1 || !d.pat.active {
		t.Fatalf("PMT PID %#x", d.pmtPID)
	}
	rest := sec[183:]
	d.Write(tsPacket(pidPAT, true, 1, append([]byte{byte(len(rest))}, rest...)))
	if d.pmtPID != 0x1020 || d.program != 1 {
		t.Fatalf("PMT PID %#x, program %d", d.pmtPID, d.program)
	}
}

// TestPMTVersionSameStreams reads a PMT of a new version listing the same
// streams: they carry on as they were.
func TestPMTVersionSameStreams(t *testing.T) {
	m, err := NewMuxer([]*av.Track{aacTrack()}, MuxerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	patLen := int(m.tables[1]&0x0f)<<8 | int(m.tables[2]) + 3
	pat, pmt := m.tables[:patLen], m.tables[patLen:]
	d := NewDemuxer(DemuxerConfig{})
	d.Write(tsPacket(pidPAT, true, 0, append([]byte{0}, pat...)))
	d.Write(tsPacket(DefaultPMTPID, true, 0, append([]byte{0}, pmt...)))
	if len(d.order) != 1 {
		t.Fatalf("%d streams", len(d.order))
	}
	s := d.order[0]
	v1 := append([]byte(nil), pmt[:len(pmt)-4]...)
	v1[5] = v1[5]&^0x3e | 1<<1
	d.Write(tsPacket(DefaultPMTPID, true, 1, append([]byte{0}, finishSectionRaw(v1)...)))
	if d.pmtVersion != 1 || len(d.order) != 1 || d.order[0] != s {
		t.Fatalf("version %d, %d streams", d.pmtVersion, len(d.order))
	}
}

// TestVideoSetsMissing reads an H.264 SPS without a PPS and an H.265 VPS
// alone: no track until the rest come.
func TestVideoSetsMissing(t *testing.T) {
	d := NewDemuxer(DemuxerConfig{})
	for codec, au := range map[av.CodecID][]byte{
		av.CodecH264: {0, 0, 0, 1, 0x67, 0x42, 0, 0x1e},
		av.CodecH265: {0, 0, 0, 1, 0x40, 0x01, 0x0c},
	} {
		s := &demuxStream{codec: codec, idx: -1}
		d.order = []*demuxStream{s}
		d.video(s, 0, 0, au)
		if s.track != nil || s.sps == nil && s.vps == nil {
			t.Fatalf("%v: %+v", codec, s)
		}
	}
}

// TestOpusBadPacket reads an Opus packet whose duration cannot be told: it
// is delivered, and the next one is 20 ms after it.
func TestOpusBadPacket(t *testing.T) {
	var c capture
	d := NewDemuxer(c.config())
	s := &demuxStream{codec: av.CodecOpus, idx: -1, opusCode: 2}
	d.order = []*demuxStream{s}
	// Code 3 packets without their frame count byte, then a 20 ms SILK one.
	d.opusPackets(s, 0, []byte{0x7f, 0xe0, 1, 0x03, 0x7f, 0xe0, 2, 0x08, 1})
	d.Flush()
	if len(c.packets) != 2 || c.packets[1].DTS-c.packets[0].DTS != 20e6 {
		t.Fatalf("%+v", c.packets)
	}
}
