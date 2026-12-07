package webrtc

import (
	"errors"
	"testing"
	"time"

	"github.com/lesismal/fib/webrtc/sctp"
)

// TestEventQueueOverflowCloses checks that a PeerConnection whose callbacks
// fall too far behind, by count or by the bytes of data channel messages,
// is closed when its mutex is next released, rather than left to queue what
// the peer sends without bound; the callbacks already queued still run.
func TestEventQueueOverflowCloses(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fill  func(pc *PeerConnection)
		under func(pc *PeerConnection)
	}{
		{"events", func(pc *PeerConnection) {
			for range maxQueuedEvents + 1 {
				pc.queue(func() {})
			}
		}, func(pc *PeerConnection) {
			for range maxQueuedEvents {
				pc.queue(func() {})
			}
		}},
		{"bytes", func(pc *PeerConnection) {
			pc.queueSized(func() {}, maxQueuedBytes/2)
			pc.queueSized(func() {}, maxQueuedBytes/2+1)
		}, func(pc *PeerConnection) {
			pc.queueSized(func() {}, maxQueuedBytes)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pc := &PeerConnection{timer: time.NewTimer(time.Hour), mux: &Mux{}}
			defer pc.timer.Stop()
			pc.mu.Lock()
			tc.under(pc)
			pc.unlock()
			if pc.closed || pc.queuedBytes != 0 {
				t.Fatalf("closed %v at the bound, %d bytes left counted", pc.closed, pc.queuedBytes)
			}
			pc.mu.Lock()
			tc.fill(pc)
			if !pc.overflowed {
				t.Fatal("not overflowed past the bound")
			}
			pc.unlock()
			if !pc.closed {
				t.Fatal("not closed past the bound")
			}
			if len(pc.events) != 0 || pc.queuedBytes != 0 {
				t.Fatalf("%d events and %d bytes left queued", len(pc.events), pc.queuedBytes)
			}
		})
	}
}

// TestEventQueueDropsRTP checks that an RTP packet for a track is dropped,
// not queued, while maxQueuedRTP callbacks wait.
func TestEventQueueDropsRTP(t *testing.T) {
	out, in := srtpPair(t)
	tr := &TrackRemote{ssrc: 1}
	tr.ready.Store(true)
	fn := func([]byte) {}
	tr.onRTP.Store(&fn)
	pc := &PeerConnection{
		srtpIn: in,
		tracks: map[uint32]*TrackRemote{1: tr},
		cfg:    Configuration{MaxRemoteSSRCs: 8},
	}
	tr.pc = pc
	packet := func(seq byte) []byte {
		b, err := out.ProtectRTP(nil, []byte{0x80, 96, 0, seq, 0, 0, 0, 1, 0, 0, 0, 1, 0xaa})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	pc.handleRTP(packet(1), time.Now())
	if len(pc.events) != 1 {
		t.Fatalf("%d events for a packet", len(pc.events))
	}
	for len(pc.events) < maxQueuedRTP {
		pc.queue(func() {})
	}
	pc.handleRTP(packet(2), time.Now())
	if len(pc.events) != maxQueuedRTP {
		t.Fatalf("%d events, want the packet dropped at %d", len(pc.events), maxQueuedRTP)
	}
}

// TestMaxDataChannels checks that Configuration.MaxDataChannels caps the
// data channels of the PeerConnection's SCTP association.
func TestMaxDataChannels(t *testing.T) {
	pc := &PeerConnection{cfg: Configuration{MaxDataChannels: 1}}
	pc.newSCTP()
	if _, err := pc.sctp.OpenChannel(sctp.ChannelOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pc.sctp.OpenChannel(sctp.ChannelOptions{}); !errors.Is(err, sctp.ErrTooManyChannels) {
		t.Fatalf("a channel past the cap: %v", err)
	}
}
