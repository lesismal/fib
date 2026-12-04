//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webrtc

import (
	stdtls "crypto/tls"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/tls"
	"github.com/lesismal/fib/webrtc/rtp"
	"github.com/lesismal/fib/webrtc/sdp"
	"github.com/lesismal/fib/webrtc/turn"
)

// TestAnswerOnClosedPeerConnection has the answerer close from its
// signaling state callback, which runs inside SetRemoteDescription: Answer
// then fails creating the answer.
func TestAnswerOnClosedPeerConnection(t *testing.T) {
	a, b := pair(t, false)
	b.OnSignalingStateChange(func(s SignalingState) {
		if s == SignalingStateHaveRemoteOffer {
			_ = b.Close()
		}
	})
	openChannel(t, a, "x")
	offer, err := a.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	if _, err := Answer(t.Context(), b, offer); !errors.Is(err, ErrClosed) {
		t.Fatalf("Answer on a PeerConnection closed meanwhile: %v", err)
	}
}

// TestAnswerWithUnusableCertificate gives the answerer a certificate
// without a private key: as the DTLS server, which an active offerer makes
// it, it cannot make its DTLS connection, and setting the answer fails.
func TestAnswerWithUnusableCertificate(t *testing.T) {
	e := startEngine(t)
	cert, err := tls.GenerateWebRTCCertificate()
	if err != nil {
		t.Fatal(err)
	}
	a := newPC(t, Configuration{Mux: loopbackMux(t, e)})
	b := newPC(t, Configuration{Engine: e, ListenAddr: "127.0.0.1:0",
		Certificates: []stdtls.Certificate{{Certificate: cert.Certificate}}})
	openChannel(t, a, "x")
	offer, err := a.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	offer.SDP = strings.ReplaceAll(offer.SDP, "a=setup:actpass", "a=setup:active")
	if _, err := Answer(t.Context(), b, offer); !errors.Is(err, tls.ErrDTLSConfig) {
		t.Fatalf("Answer with a certificate without a key: %v", err)
	}
}

// TestTURNDialRefused has the dial to a TURN server over TCP fail at once,
// on an engine that has stopped: the relay fails, and gathering goes on
// without it.
func TestTURNDialRefused(t *testing.T) {
	e := startEngine(t)
	pc := newPC(t, Configuration{Engine: e, ListenAddr: "127.0.0.1:0",
		ICEServers: []ICEServer{{URLs: []string{"turn:127.0.0.1:1?transport=tcp"}, Username: "u", Credential: "p"}}})
	config := fib.DefaultConfig()
	config.LogSettings = false
	stopped, err := fib.New(config)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- stopped.Run() }()
	stopped.Stop()
	select {
	case <-done:
	case <-time.After(waitTimeout):
		t.Fatal("the engine did not stop")
	}
	t.Cleanup(func() { _ = stopped.Close() })
	pc.mu.Lock()
	pc.cfg.Engine = stopped
	pc.mu.Unlock()
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	pc.mu.Lock()
	failed := len(pc.relays) == 1 && pc.relays[0].failed
	pc.mu.Unlock()
	if !failed {
		t.Fatal("the relay of a dial that failed did not fail")
	}
	wait(t, pc.GatheringComplete(), "gathering complete")
}

// TestMuxBindAfterClose binds no address on a Mux that has closed.
func TestMuxBindAfterClose(t *testing.T) {
	m := loopbackMux(t, startEngine(t))
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if m.bind(netip.MustParseAddrPort("127.0.0.1:9"), &PeerConnection{}) {
		t.Fatal("a closed Mux bound an address")
	}
}

// TestInactiveSectionWithoutOffer writes no inactive section without a
// remote description, for a mid it lacks, or for a section of no format.
func TestInactiveSectionWithoutOffer(t *testing.T) {
	pc := &PeerConnection{}
	if pc.inactiveSection("0") != nil {
		t.Fatal("an inactive section with no remote description")
	}
	pc.remoteDesc = sdp.New(1, 1)
	if pc.inactiveSection("0") != nil {
		t.Fatal("an inactive section for a mid the remote lacks")
	}
	md := &sdp.MediaDescription{Lines: []sdp.Line{{Type: 'm', Value: "audio 9 UDP/TLS/RTP/SAVPF"}}}
	md.SetMid("0")
	pc.remoteDesc.AddMedia(md)
	if pc.inactiveSection("0") != nil {
		t.Fatal("an inactive section for a section of no format")
	}
}

// TestLiteTimeoutBeforeContact leaves a lite PeerConnection that has heard
// nothing yet as it is.
func TestLiteTimeoutBeforeContact(t *testing.T) {
	pc := &PeerConnection{cfg: Configuration{ICELite: true}, iceState: ICEConnectionStateChecking}
	pc.checkLiteTimeout(time.Now())
	if pc.iceState != ICEConnectionStateChecking {
		t.Fatalf("ICE state %v", pc.iceState)
	}
}

// TestRelayPacketNotTheServers passes on a packet the TURN client does not
// take as its server's.
func TestRelayPacketNotTheServers(t *testing.T) {
	client, err := turn.NewClient(turn.ClientConfig{
		Server: netip.MustParseAddrPort("127.0.0.1:3478"),
		Send:   func(netip.AddrPort, []byte) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	pc := &PeerConnection{}
	r := &relay{r: turn.NewICERelay(nil, localID+1, client)}
	if pc.relayPacket(r, []byte{0xff, 1, 2, 3}, time.Now()) || !pc.lastRecv.IsZero() {
		t.Fatal("a packet not the server's taken as its")
	}
}

// TestTURNStreamDataAfterClose drops what a TURN server's connection
// delivers once the PeerConnection has closed.
func TestTURNStreamDataAfterClose(t *testing.T) {
	r := &relay{}
	h := &turnStream{pc: &PeerConnection{closed: true}, r: r}
	h.OnData(nil, []byte{0, 1, 0, 0})
	if len(r.buf) != 0 {
		t.Fatalf("%d bytes kept", len(r.buf))
	}
}

// TestHistoryGone keeps no copy for a track whose history its last sender
// released between the check and the lock, and resends nothing for a
// sender that has lost its track.
func TestHistoryGone(t *testing.T) {
	tr := NewTrackLocal(Codec{MimeType: "audio/opus", ClockRate: 48000}, "a", "s")
	tr.histOn.Store(true)
	if id := tr.remember(&rtp.Packet{}, nil); id != 0 {
		t.Fatalf("kept as %d", id)
	}
	s := &RTPSender{sent: make([]sentRecord, 1)}
	s.sent[0].id = 1
	pc := &PeerConnection{}
	pc.retransmit(s, 0, time.Now())
	if s.rtxPackets != 0 {
		t.Fatalf("%d packets resent", s.rtxPackets)
	}
}
