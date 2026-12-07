package rtsp

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/hub"
)

// receiveUDP publishes keyframes on pub until the player's RTP socket gets
// a datagram, which a player subscribed after PLAY's response may need.
func receiveUDP(t *testing.T, pub *hub.Publisher, rtpConn *net.UDPConn) {
	t.Helper()
	var key []byte
	for _, pkt := range testPackets(20) {
		if pkt.Track == 0 && pkt.Keyframe {
			key = pkt.Data
			break
		}
	}
	deadline := time.Now().Add(testTimeout)
	for i := 0; ; i++ {
		at := time.Duration(i) * 40 * time.Millisecond
		pub.WritePacket(&av.Packet{Track: 0, DTS: at, PTS: at, Keyframe: true, Data: key})
		_ = rtpConn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		if _, _, err := rtpConn.ReadFromUDP(make([]byte, 2048)); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the player never received a datagram")
		}
	}
}

// TestServerCloseUDP checks that CloseUDP removes the server's UDP
// bindings, ends the sessions over UDP and leaves those over TCP, and that
// ListenUDP binds the same ports again after it.
func TestServerCloseUDP(t *testing.T) {
	h := hub.New(hub.Config{})
	base, srv, e := serve(t, ServerConfig{Hub: h})
	pub := publishHub(t, h, "s")
	defer pub.Close()

	udpPlayer, rtpConn, _, _ := playUDP(t, base, srv, "s")
	receiveUDP(t, pub, rtpConn)
	tcpPlayer := dialRaw(t, base)
	expect(t, tcpPlayer.do(MethodDescribe, base+"s"), StatusOK)
	expect(t, tcpPlayer.do(MethodSetup, base+"s/trackID=0", "Transport: RTP/AVP/TCP;unicast;interleaved=0-1"), StatusOK)
	expect(t, tcpPlayer.do(MethodPlay, base+"s"), StatusOK)

	rtpPort, rtcpPort := srv.UDPPorts()
	if rtpPort == 0 || rtcpPort == 0 {
		t.Fatal("no UDP ports after ListenUDP")
	}
	if err := srv.CloseUDP(); err != nil {
		t.Fatal(err)
	}
	if p, q := srv.UDPPorts(); p != 0 || q != 0 {
		t.Fatalf("UDP ports %d, %d after CloseUDP", p, q)
	}
	srv.mu.Lock()
	routes, ssrcRoutes := len(srv.routes), len(srv.ssrcRoutes)
	srv.mu.Unlock()
	if routes != 0 || ssrcRoutes != 0 {
		t.Fatalf("%d routes and %d SSRC routes after CloseUDP", routes, ssrcRoutes)
	}
	// A second CloseUDP does nothing.
	if err := srv.CloseUDP(); err != nil {
		t.Fatal(err)
	}

	// The UDP player's connection is closed; next reads with a deadline.
	for {
		if _, ok := udpPlayer.next(true).(error); ok {
			break
		}
	}
	// The TCP player goes on.
	expect(t, tcpPlayer.do(MethodOptions, base+"s"), StatusOK)
	// A SETUP over UDP is refused, one over TCP taken.
	r := dialRaw(t, base)
	expect(t, r.do(MethodDescribe, base+"s"), StatusOK)
	expect(t, r.do(MethodSetup, base+"s/trackID=0", "Transport: RTP/AVP;unicast;client_port=5000-5001"), StatusUnsupportedTransport)
	expect(t, r.do(MethodSetup, base+"s/trackID=0", "Transport: RTP/AVP/TCP;unicast;interleaved=0-1"), StatusOK)

	// ListenUDP again, on the ports CloseUDP freed, and play over UDP.
	srv.mu.Lock()
	srv.config.UDPRTPAddr = "127.0.0.1:" + strconv.Itoa(rtpPort)
	srv.config.UDPRTCPAddr = "127.0.0.1:" + strconv.Itoa(rtcpPort)
	srv.mu.Unlock()
	if err := srv.ListenUDP(e); err != nil {
		t.Fatal(err)
	}
	if p, q := srv.UDPPorts(); p != rtpPort || q != rtcpPort {
		t.Fatalf("UDP ports %d, %d again, want %d, %d", p, q, rtpPort, rtcpPort)
	}
	_, rtpConn, _, _ = playUDP(t, base, srv, "s")
	receiveUDP(t, pub, rtpConn)
	if err := srv.CloseUDP(); err != nil {
		t.Fatal(err)
	}
}

// TestServerCloseUDPRace checks a SETUP that CloseUDP overtakes: one that
// finds no bindings in prepare, and one whose bindings went before its
// routes were added.
func TestServerCloseUDPRace(t *testing.T) {
	srv := NewServer(ServerConfig{})
	if err := srv.CloseUDP(); err != nil {
		t.Fatalf("CloseUDP without ListenUDP: %v", err)
	}
	sess := &session{sc: &ServerConn{s: srv}}
	if _, ok := sess.prepare(&stream{}, Transport{ClientPort: [2]int{5000, 5001}}); ok {
		t.Fatal("prepare over UDP without bindings")
	}
	st := &stream{udp: &serverUDP{}, rtpOut: &udpSender{}, rtcpOut: &udpSender{}}
	if sess.addRoutes(st, Transport{SSRC: 1, HasSSRC: true}) {
		t.Fatal("routes added for removed bindings")
	}
	if !st.rtpOut.closed || !st.rtcpOut.closed {
		t.Fatal("the stream's UDP peers left open")
	}
	if len(srv.routes) != 0 || len(srv.ssrcRoutes) != 0 {
		t.Fatal("routes added for removed bindings")
	}
}
