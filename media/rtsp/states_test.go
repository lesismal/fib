//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package rtsp

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/codec/h264"
	"github.com/lesismal/fib/media/hub"
	"github.com/lesismal/fib/media/rtpcodec"
	"github.com/lesismal/fib/webrtc/rtp"
)

// rtpBytes marshals an RTP packet of payload type 96.
func rtpBytes(t *testing.T, seq uint16, ts uint32, marker bool, payload []byte) []byte {
	t.Helper()
	b, err := (&rtp.Packet{Header: rtp.Header{PayloadType: 96, SequenceNumber: seq, Timestamp: ts, SSRC: 7, Marker: marker}, Payload: payload}).Append(nil)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// idrNAL is an IDR slice, a keyframe of its own.
var idrNAL = append([]byte{0x65}, bytes.Repeat([]byte{1}, 40)...)

// h264Format returns the format of the test H.264 track.
func h264Format(t *testing.T) *rtpcodec.Format {
	t.Helper()
	f, err := rtpcodec.NewFormat(testTracks(t)[0], 96)
	if err != nil {
		t.Fatal(err)
	}
	f.Control = "trackID=0"
	return f
}

// handClient returns a Client with one H.264 stream, as if set up, without
// a connection, whose timer does nothing when it fires.
func handClient(t *testing.T, publish bool) (*Client, *clientStream) {
	t.Helper()
	f := h264Format(t)
	st := &clientStream{format: f}
	if !publish {
		dp, err := rtpcodec.NewDepacketizer(f, rtpcodec.DepacketizerConfig{})
		if err != nil {
			t.Fatal(err)
		}
		st.dp = dp
	}
	c := &Client{
		config: ClientConfig{RequestTimeout: time.Minute, ReadTimeout: time.Minute, MTU: rtpcodec.DefaultMTU,
			MaxQueuedBytes: DefaultMaxQueuedBytes, UserAgent: "t"},
		url: "rtsp://127.0.0.1/s", publish: publish, streams: []*clientStream{st}, tracks: []*av.Track{f.Track},
	}
	c.timer = time.AfterFunc(time.Hour, func() {})
	t.Cleanup(func() { c.timer.Stop() })
	return c, st
}

// stoppedEngine returns an engine that has stopped.
func stoppedEngine(t *testing.T) *fib.Engine {
	t.Helper()
	config := fib.DefaultConfig()
	config.Name = "rtsp-stopped-" + t.Name()
	config.LogSettings = false
	e, err := fib.New(config)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Run() }()
	e.Stop()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("engine did not stop")
	}
	t.Cleanup(func() { _ = e.Close() })
	return e
}

// drainedConn returns a connection of e to a peer that reads and drops
// what it gets.
func drainedConn(t *testing.T, e *fib.Engine) *fib.Connection {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(testTimeout))
		_, _ = io.Copy(io.Discard, c)
	}()
	done := make(chan *fib.Connection, 1)
	if err := e.DialWithHandler("tcp", ln.Addr().String(), testTimeout, fib.HandlerFuncs{}, func(c *fib.Connection, err error) { done <- c }); err != nil {
		t.Fatal(err)
	}
	var c *fib.Connection
	select {
	case c = <-done:
	case <-time.After(testTimeout):
		t.Fatal("dial timed out")
	}
	if c == nil {
		t.Fatal("dial failed")
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestClientTimerAndReceive(t *testing.T) {
	c, st := handClient(t, false)
	var pkts int
	c.config.OnPacket = func(*av.Packet) { pkts++ }
	// A response with no request pending is dropped.
	c.onResponse(&Response{StatusCode: StatusOK, Header: Header{{"CSeq", "1"}}})
	// A pending request arms its deadline, and the timer leaves it until
	// then.
	c.pending = &pendingRequest{req: &Request{Method: MethodOptions}, cb: func(*Response) {}, deadline: time.Now().Add(time.Minute)}
	c.scheduleNext()
	c.onTimer()
	c.pending = nil
	// Before streaming nothing is due.
	c.onTimer()
	if c.done {
		t.Fatal("ended early")
	}
	c.state, c.lastRx = stateStreaming, time.Now()
	// A datagram that is no RTP packet is dropped.
	c.receiveRTP(st, time.Now(), []byte{1, 2})
	// Over a reorder buffer: a gap holds the packet after it, and the
	// timer gives the gap up.
	st.reorder = rtpcodec.NewReorder(8, time.Millisecond)
	now := time.Now()
	c.receiveRTP(st, now, rtpBytes(t, 1, 1000, true, idrNAL))
	c.receiveRTP(st, now, rtpBytes(t, 3, 4600, true, idrNAL))
	c.scheduleNext()
	time.Sleep(20 * time.Millisecond)
	c.onTimer()
	if c.done || pkts < 2 {
		t.Fatal(c.done, pkts)
	}
	// A frame cut short by the end is flushed out.
	st.reorder = nil
	c.receiveRTP(st, time.Now(), rtpBytes(t, 4, 8200, false, idrNAL))
	got := pkts
	c.lock()
	c.failLocked(errors.New("end"))
	c.unlock()
	if pkts != got+1 {
		t.Fatal("not flushed", pkts, got)
	}
	// Once done, the timer and the data of either transport do nothing.
	c.onTimer()
	(*clientHandler)(c).OnData(nil, []byte("RTSP/1.0 200 OK\r\n\r\n"))
	(&clientUDPHandler{c: c, st: st}).OnData(nil, nil)

	// A close while the dial is on leaves the end to the dial.
	c2, _ := handClient(t, false)
	c2.closing.Store(true)
	c2.onTimer()
	if c2.done {
		t.Fatal("closed before the dial ended")
	}
	// Once it has its connection, the close ends it.
	c2.conn = drainedConn(t, run(t))
	c2.onTimer()
	if !c2.done {
		t.Fatal("close not heard")
	}
	// A publishing client takes no RTP.
	c3, st3 := handClient(t, true)
	c3.state = stateStreaming
	c3.receiveRTP(st3, time.Now(), rtpBytes(t, 1, 1, true, idrNAL))
}

func TestClientSetupEdges(t *testing.T) {
	e := run(t)
	// A track the SDP cannot describe fails the ANNOUNCE.
	c, _ := handClient(t, true)
	c.streams = []*clientStream{{format: &rtpcodec.Format{Track: &av.Track{Codec: av.CodecUnknown}}}}
	c.announce()
	if !c.done {
		t.Fatal("announced a track without a description")
	}
	// RTP-Info without an RTP time sets no origin.
	c, st := handClient(t, false)
	c.onPlay(&Response{Header: Header{{"RTP-Info", "url=rtsp://127.0.0.1/s/trackID=0;seq=5"}}})
	if c.state != stateStreaming || st.originSet {
		t.Fatal(c.state, st.originSet)
	}
	// An MTU no packetizer can work with fails the SETUP of a publisher.
	c, _ = handClient(t, true)
	c.config.MTU = 1
	c.onSetup(0, &Response{Header: Header{{"Transport", "RTP/AVP/TCP;unicast;interleaved=0-1"}}})
	if !c.done {
		t.Fatal("set up with an MTU too small")
	}
	// A server whose RTP port is the last one has no RTCP port to give, nor
	// room for the next one: the SETUP fails.
	c, st = handClient(t, false)
	c.config.Engine, c.config.Transport = e, TransportUDP
	c.conn = drainedConn(t, e)
	st.rtpBind, st.rtcpBind, st.rtpPort, st.rtcpPort = 1000, 1001, 5000, 5001
	c.lock()
	c.onSetup(0, &Response{Header: Header{{"Transport", "RTP/AVP;unicast;client_port=5000-5001;server_port=65535"}}})
	done := c.done
	c.failLocked(ErrClientClosed)
	c.unlock()
	if !done {
		t.Fatal("set up with no RTCP port")
	}
	// A dial that ends after the client did closes its connection.
	c, _ = handClient(t, false)
	c.done = true
	conn := drainedConn(t, e)
	c.onDialed(conn, nil)
	// Ports bound for a client that ended meanwhile are let go, and a
	// failed bind ends the client.
	c, _ = handClient(t, false)
	c.config.Engine, c.done = e, true
	c.bindUDP(0)
	if c.streams[0].rtpPort != 0 {
		t.Fatal("ports kept")
	}
	c, _ = handClient(t, false)
	c.config.Engine = stoppedEngine(t)
	c.bindUDP(0)
	if !c.done {
		t.Fatal("bind on a stopped engine")
	}
}

func TestClientWriteEdges(t *testing.T) {
	e := run(t)
	c, st := handClient(t, true)
	c.conn = drainedConn(t, e)
	c.state = stateStreaming
	st.tcp = true
	pk, err := rtpcodec.NewPacketizer(st.format, rtpcodec.PacketizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	st.pk = pk
	// Past the backlog limit a packet is dropped.
	c.config.MaxQueuedBytes = -1
	if err := c.WritePacket(&av.Packet{Track: 0, Keyframe: true, Data: h264.AppendAVCC(nil, idrNAL)}); err != nil {
		t.Fatal(err)
	}
	// A packet the packetizer cannot split fails.
	c.config.MaxQueuedBytes = DefaultMaxQueuedBytes
	if err := c.WritePacket(&av.Packet{Track: 0, Data: []byte{0, 0, 0, 9}}); err == nil {
		t.Fatal("malformed packet written")
	}
	// Play and Publish fail at once on an engine that stopped, with the
	// credentials of the config.
	if _, err := Play(ClientConfig{Engine: stoppedEngine(t), Username: "u", Password: "p"}, "rtsp://127.0.0.1:1/s"); err == nil {
		t.Fatal("dialed on a stopped engine")
	}
}

func TestServerStateEdges(t *testing.T) {
	u := "alice"
	sc := &ServerConn{}
	sc.user.Store(&u)
	if sc.User() != "alice" {
		t.Fatal(sc.User())
	}
	// A closed connection's timer and data do nothing.
	(&ServerConn{closed: true}).onTimer()
	h := hub.New(hub.Config{})
	defer h.Close()
	base, srv, e := serve(t, ServerConfig{Hub: h})
	conn := dialedConn(t, e)
	conn.SetAttachment(&ServerConn{closed: true})
	srv.OnData(conn, []byte("OPTIONS * RTSP/1.0\r\nCSeq: 1\r\n\r\n"))
	// A UDP peer of a binding the server serves needs nothing; a datagram
	// routed to a connection that closed is dropped.
	ue := run(t, fib.Binding{Network: "udp", Addr: "127.0.0.1:0", Handler: srv})
	peer := netip.MustParseAddrPort("127.0.0.1:9")
	pc, err := ue.OpenUDPPeer(0, peer)
	if err != nil {
		t.Fatal(err)
	}
	srv.OnOpen(pc)
	srv.mu.Lock()
	srv.routes[peer] = &udpRoute{sc: &ServerConn{closed: true}}
	srv.mu.Unlock()
	(&udpHandler{s: srv}).OnData(pc, rtpBytes(t, 1, 1, true, idrNAL))

	// An ANNOUNCE with a Content-Base, and a UDP SETUP whose RTP port is
	// the last one, which leaves no room for the RTCP port: refused.
	r := dialRaw(t, base)
	expect(t, r.do(MethodAnnounce, base+"rec", "Content-Type: application/sdp", "Content-Base: "+base+"rec/", "Body: "+testSDP), StatusOK)
	expect(t, r.do(MethodSetup, base+"rec/streamid=0", "Transport: RTP/AVP;unicast;client_port=65535;mode=record"), StatusUnsupportedTransport)
	// A stream with a track that is not there describes the others.
	pub, err := h.Publish("holes", []*av.Track{nil, testTracks(t)[0]}, hub.PublishInfo{})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	expect(t, dialRaw(t, base).do(MethodDescribe, base+"holes"), StatusOK)

	// A request whose header is over the limit is answered 413.
	base2, _, _ := serve(t, ServerConfig{Hub: h, MaxHeaderBytes: 128})
	r2 := dialRaw(t, base2)
	r2.send("OPTIONS " + base2 + " RTSP/1.0\r\nCSeq: 1\r\nX-Pad: " + strings.Repeat("a", 512) + "\r\n\r\n")
	if m, ok := r2.next(false).(*Response); !ok || m.StatusCode != StatusRequestEntityTooLarge {
		t.Fatalf("%+v", m)
	}

	// An MTU no packetizer can work with fails the SETUP of a player.
	h3 := hub.New(hub.Config{})
	defer h3.Close()
	base3, _, _ := serve(t, ServerConfig{Hub: h3, MTU: 1})
	pub3 := publishHub(t, h3, "m")
	defer pub3.Close()
	r3 := dialRaw(t, base3)
	expect(t, r3.do(MethodDescribe, base3+"m"), StatusOK)
	expect(t, r3.do(MethodSetup, base3+"m/trackID=0", "Transport: RTP/AVP/TCP;unicast;interleaved=0-1"), StatusUnsupportedMediaType)
	// The session it made has no stream to play.
	expect(t, r3.do(MethodPlay, base3+"m"), StatusMethodNotValidInState)
}

func TestSessionEdges(t *testing.T) {
	// A session that does not record takes no RTP.
	(&session{}).receiveRTP(&stream{}, time.Now(), nil)
	// A gap held in a reorder buffer is due later.
	r := rtpcodec.NewReorder(8, time.Hour)
	now := time.Now()
	for _, seq := range []uint16{1, 3} {
		var p rtp.Packet
		if err := p.Unmarshal(rtpBytes(t, seq, 1, true, idrNAL)); err != nil {
			t.Fatal(err)
		}
		r.Push(now, &p, func(*rtp.Packet) {})
	}
	s := &session{streams: []*stream{{reorder: r}}}
	if at, ok := s.onTimer(now); !ok || !at.After(now) {
		t.Fatal(at, ok)
	}
	// A recording that ends mid-frame publishes what it has of the frame.
	h := hub.New(hub.Config{})
	defer h.Close()
	f := h264Format(t)
	pub, err := h.Publish("rec", []*av.Track{f.Track}, hub.PublishInfo{})
	if err != nil {
		t.Fatal(err)
	}
	snk := newSink()
	sub, err := h.Subscribe("rec", snk, hub.SubscribeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	dp, err := rtpcodec.NewDepacketizer(f, rtpcodec.DepacketizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	var p rtp.Packet
	if err := p.Unmarshal(rtpBytes(t, 1, 1000, false, idrNAL)); err != nil {
		t.Fatal(err)
	}
	_ = dp.Depacketize(&p, func(*av.Packet) { t.Fatal("frame out before its end") })
	s = &session{sc: &ServerConn{s: NewServer(ServerConfig{Hub: h})}, pub: pub, pubTracks: []*av.Track{f.Track},
		streams: []*stream{{format: f, dp: dp}}}
	s.close()
	snk.wait(t, "flushed frame", func(s *sink) bool { return len(s.pkts) == 1 })
}

func TestPlayerTCPEdges(t *testing.T) {
	e := run(t)
	f := h264Format(t)
	pk, err := rtpcodec.NewPacketizer(f, rtpcodec.PacketizerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	st := &stream{format: f, tcp: true, pk: pk, srSent: true}
	conn := drainedConn(t, e)
	p := &player{c: conn, tracks: []*av.Track{f.Track}, streams: []*stream{st}, hardLimit: 1 << 40}
	// A frame over a megabyte lets its buffer go.
	big := h264.AppendAVCC(nil, append([]byte{0x65}, make([]byte, 1100<<10)...))
	p.OnPacket(&av.Packet{Track: 0, Keyframe: true, Data: big})
	if p.buf != nil || p.closed {
		t.Fatal(len(p.buf), p.closed)
	}
	// A player too far behind is let go.
	p.hardLimit = -1
	p.OnPacket(&av.Packet{Track: 0, DTS: time.Millisecond, PTS: time.Millisecond, Keyframe: true, Data: h264.AppendAVCC(nil, idrNAL)})
	if !p.closed {
		t.Fatal("kept a player past the hard limit")
	}
	// A send that fails stops the player.
	waitClosed(t, conn)
	p.closed = false
	p.OnPacket(&av.Packet{Track: 0, DTS: 2 * time.Millisecond, PTS: 2 * time.Millisecond, Keyframe: true, Data: h264.AppendAVCC(nil, idrNAL)})
	if !p.closed {
		t.Fatal("sent on a closed connection")
	}
}

// waitClosed waits until a send on c fails.
func waitClosed(t *testing.T, c *fib.Connection) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for c.Send([]byte{0}) == nil {
		if time.Now().After(deadline) {
			t.Fatal("connection still open")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPusherEdges(t *testing.T) {
	// A closed pusher ignores tracks.
	(&Pusher{closed: true}).OnTracks(testTracks(t))
	// A publish that cannot start ends the subscription.
	h := hub.New(hub.Config{})
	defer h.Close()
	pub := publishHub(t, h, "s")
	defer pub.Close()
	sub, err := h.Subscribe("s", newSink(), hub.SubscribeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := &Pusher{url: "rtsp://127.0.0.1:1/s", sub: sub}
	p.OnTracks(testTracks(t))
	if !p.closed || p.err == nil {
		t.Fatal(p.closed, p.err)
	}
}

func TestParseAndAuthEdges(t *testing.T) {
	// A blank line among the header lines is skipped.
	msg, h, err := parseHead([]byte("OPTIONS * RTSP/1.0\r\n\r\nCSeq: 1\r\n"))
	if err != nil || msg.(*Request).Method != MethodOptions || h.Get("CSeq") != "1" {
		t.Fatal(msg, h, err)
	}
	// An absolute URI with only a query names the root's.
	if !sameURI("rtsp://h?x=1", "/?x=1") {
		t.Fatal("query-only URI")
	}
	if p := parseAuthParams("novalue"); len(p) != 0 {
		t.Fatal(p)
	}
	// Digest credentials of another algorithm are refused.
	a := newAuthServer("r", AuthDigest, 0)
	now := time.Now()
	authz := `Digest username="alice", realm="r", nonce="` + a.nonce(now) + `", uri="rtsp://h/s", algorithm=SHA-256, response="00"`
	if _, ok, _ := a.verify(MethodDescribe, "rtsp://h/s", authz, now, func(string) (string, bool) { return "secret", true }); ok {
		t.Fatal("SHA-256 credentials taken")
	}
}
