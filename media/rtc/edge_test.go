//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package rtc

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/webrtc"
	"github.com/lesismal/fib/webrtc/rtp"
	"github.com/lesismal/fib/webrtc/sdp"
)

const emptyAnswer = "v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\n"

// TestReceiverEdges: a codec switch to another codec of the section makes
// a new track, a packet of a payload type not in use is passed by, and
// closing flushes the frame a depacketizer holds.
func TestReceiverEdges(t *testing.T) {
	m := loadTS(t, "testdata/h264_opus.ts")
	desc, err := sdp.ParseString("v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\n" +
		"m=video 9 UDP/TLS/RTP/SAVPF 102 45\r\na=mid:0\r\na=sendonly\r\n" +
		"a=rtpmap:102 H264/90000\r\na=fmtp:102 packetization-mode=1\r\na=rtpmap:45 AV1/90000\r\n")
	if err != nil {
		t.Fatal(err)
	}
	r := newReceiver(recvConfig{pliInterval: time.Millisecond}, desc, true)
	var tracks [][]*av.Track
	var got []*av.Packet
	r.onTracks = func(tr []*av.Track) { tracks = append(tracks, tr) }
	r.onPacket = func(p *av.Packet) { got = append(got, p) }
	st := r.streams[0]
	r.mu.Lock()
	if !r.use(st, 45) || r.tracks[0].Codec != av.CodecAV1 || len(tracks) != 1 {
		t.Fatalf("AV1 not taken: %v", r.tracks)
	}
	if !r.use(st, 102) {
		t.Fatal("H.264 not taken")
	}
	r.depacketize(st, time.Now(), &rtp.Packet{Header: rtp.Header{PayloadType: 45}})
	// The packets of the first video frame but its marker: the frame
	// waits in the depacketizer.
	var first []*av.Packet
	for _, p := range m.packets {
		if p.Track == 0 {
			first = append(first, p)
			break
		}
	}
	for i, b := range rtpOf(t, m.tracks[0], 102, first...) {
		var p rtp.Packet
		if err := p.Unmarshal(b); err != nil {
			t.Fatal(err)
		}
		p.Marker = false
		p.SequenceNumber = uint16(100 + i)
		r.depacketize(st, time.Now(), &p)
	}
	n := len(got)
	r.mu.Unlock()
	r.close()
	if len(got) != n+1 {
		t.Fatalf("%d packets, then %d at close", n, len(got))
	}
}

// edgeEnv is an env with routes that answer offers in the ways a server
// should not, and a second Server whose PeerConnections cannot be made.
type edgeEnv struct {
	*env
	late    chan *fibhttp.Context
	deleted chan struct{}
}

func newEdgeEnv(t *testing.T) *edgeEnv {
	t.Helper()
	ee := &edgeEnv{late: make(chan *fibhttp.Context, 1), deleted: make(chan struct{}, 1)}
	var base atomic.Pointer[string]
	var bad atomic.Pointer[Server]
	answer := func(c *fibhttp.Context, body string) {
		c.Header().Set("Location", "/edge-res")
		reply(c, 201, contentTypeSDP, []byte(body))
	}
	ev := newEnvWith(t, nil, func(r *fibhttp.Router) {
		r.Post("/silent", func(c *fibhttp.Context) { c.Retain() })
		r.Post("/garbage", func(c *fibhttp.Context) { answer(c, "garbage") })
		r.Post("/nomedia", func(c *fibhttp.Context) { answer(c, emptyAnswer) })
		r.Post("/noice", func(c *fibhttp.Context) {
			answer(c, emptyAnswer+"m=video 9 UDP/TLS/RTP/SAVPF 102\r\na=mid:0\r\na=sendonly\r\n"+
				"a=rtpmap:102 H264/90000\r\na=fmtp:102 packetization-mode=1\r\n")
		})
		r.Post("/late", func(c *fibhttp.Context) {
			c.Retain()
			ee.late <- c
		})
		r.Delete("/edge-res", func(c *fibhttp.Context) {
			select {
			case ee.deleted <- struct{}{}:
			default:
			}
			reply(c, 200, "", nil)
		})
		// The server's answers, edited.
		proxy := func(target string, edit func(string) string) fibhttp.HandlerFunc {
			return func(c *fibhttp.Context) {
				offer := bytes.Clone(c.Body())
				c.Retain()
				go func() {
					defer c.Release()
					resp, err := http.Post(*base.Load()+target, contentTypeSDP, bytes.NewReader(offer))
					if err != nil {
						replyText(c, 502, "%v", err)
						return
					}
					b, _ := io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					c.Header().Set("Location", resp.Header.Get("Location"))
					reply(c, resp.StatusCode, contentTypeSDP, []byte(edit(string(b))))
				}()
			}
		}
		r.Post("/inactive", proxy("/whip/inactive", func(s string) string { return strings.ReplaceAll(s, "a=recvonly", "a=inactive") }))
		r.Post("/nocandidates", proxy("/whep/live", func(s string) string {
			var kept []string
			for _, l := range strings.SplitAfter(s, "\n") {
				if !strings.HasPrefix(l, "a=candidate") {
					kept = append(kept, l)
				}
			}
			return strings.Join(kept, "")
		}))
		r.Handle("/bad/*", fibhttp.HandlerFunc(func(c *fibhttp.Context) { bad.Load().ServeHTTP(c) }))
	})
	base.Store(&ev.base)
	srv, err := NewServer(Config{Hub: ev.hub, WHIPPrefix: "/bad/whip/", WHEPPrefix: "/bad/whep/",
		ResourcePrefix: "/bad/rtc/session/",
		WebRTC:         webrtc.Configuration{Engine: ev.engine, ListenAddr: "256.0.0.1:0"}})
	if err != nil {
		t.Fatal(err)
	}
	bad.Store(srv)
	t.Cleanup(srv.Close)
	ee.env = ev
	return ee
}

// TestClientAnswerEdges: answers a client cannot use end it.
func TestClientAnswerEdges(t *testing.T) {
	ee := newEdgeEnv(t)
	pull := func(u string) func(ClientConfig) (*Client, error) {
		return func(cfg ClientConfig) (*Client, error) { return Pull(cfg, ee.base+u) }
	}
	if _, err := closedWith(t, pull("/garbage"), ee.clientConfig()); err == nil || !strings.Contains(err.Error(), "malformed answer") {
		t.Fatalf("garbage: %v", err)
	}
	if _, err := closedWith(t, pull("/nomedia"), ee.clientConfig()); !errors.Is(err, ErrNoMedia) {
		t.Fatalf("no media: %v", err)
	}
	if _, err := closedWith(t, pull("/noice"), ee.clientConfig()); err == nil {
		t.Fatal("an answer without ICE taken")
	}
	m := loadTS(t, "testdata/h264_opus.ts")
	if _, err := closedWith(t, func(cfg ClientConfig) (*Client, error) {
		return Push(cfg, ee.base+"/inactive", m.tracks)
	}, ee.clientConfig()); !errors.Is(err, ErrNoMedia) {
		t.Fatalf("inactive: %v", err)
	}

	// An answer without candidates: ICE fails.
	ee.publish(t, "live", m)
	cfg := ee.clientConfig()
	cfg.WebRTC.ICEFailedTimeout = 200 * time.Millisecond
	if _, err := closedWith(t, pull("/nocandidates"), cfg); err == nil || !strings.Contains(err.Error(), "failed") {
		t.Fatalf("no candidates: %v", err)
	}

	// No tracks before an answer.
	c, err := Pull(ee.clientConfig(), ee.base+"/silent")
	if err != nil {
		t.Fatal(err)
	}
	if c.Tracks() != nil {
		t.Fatal("tracks before an answer")
	}
	c.Close()

	// Timed out at once: the PeerConnection made meanwhile is closed.
	cfg = ee.clientConfig()
	cfg.Timeout = time.Nanosecond
	if _, err := closedWith(t, pull("/silent"), cfg); err == nil {
		t.Fatal("no error")
	}

	// Closed while the offer is out: the session answered is deleted.
	hc := fibhttp.NewClient(ee.engine, fibhttp.DefaultClientConfig())
	defer hc.Close()
	cfg = ee.clientConfig()
	cfg.HTTPClient = hc
	late, err := Pull(cfg, ee.base+"/late")
	if err != nil {
		t.Fatal(err)
	}
	var lc *fibhttp.Context
	select {
	case lc = <-ee.late:
	case <-time.After(waitTimeout):
		t.Fatal("no offer")
	}
	late.Close()
	lc.Header().Set("Location", "/edge-res")
	reply(lc, 201, contentTypeSDP, []byte(emptyAnswer))
	lc.Release()
	select {
	case <-ee.deleted:
	case <-time.After(waitTimeout):
		t.Fatal("session not deleted")
	}
}

// TestServerEdges: PeerConnections that cannot be made, offers the server
// cannot use, and reports of streams it does not send.
func TestServerEdges(t *testing.T) {
	ee := newEdgeEnv(t)
	m := loadTS(t, "testdata/h264_opus.ts")
	ee.publish(t, "live", m)

	_, offer := ee.publishOffer(t, h264Codec)
	if resp, body := ee.request(t, "POST", "/bad/whip/x", contentTypeSDP, offer, nil); resp.StatusCode != 500 {
		t.Fatalf("WHIP: %d %s", resp.StatusCode, body)
	}
	_, play := ee.playOffer(t)
	if resp, body := ee.request(t, "POST", "/bad/whep/live", contentTypeSDP, play, nil); resp.StatusCode != 500 {
		t.Fatalf("WHEP: %d %s", resp.StatusCode, body)
	}
	// An offer to publish that only receives.
	recv := strings.ReplaceAll(offer, "a=sendonly", "a=recvonly")
	if resp, body := ee.request(t, "POST", "/whip/y", contentTypeSDP, recv, nil); resp.StatusCode != 406 {
		t.Fatalf("receive-only WHIP: %d %s", resp.StatusCode, body)
	}
	// An offer to play without DTLS fingerprints.
	var kept []string
	for _, l := range strings.SplitAfter(play, "\n") {
		if !strings.HasPrefix(l, "a=fingerprint") {
			kept = append(kept, l)
		}
	}
	if resp, _ := ee.request(t, "POST", "/whep/live", contentTypeSDP, strings.Join(kept, ""), nil); resp.StatusCode == 201 {
		t.Fatal("an offer without fingerprints answered")
	}
	// An offer to play with a rejected section.
	resp, body := ee.request(t, "POST", "/whep/live", contentTypeSDP, play+"m=audio 0 UDP/TLS/RTP/SAVPF 0\r\na=mid:9\r\n", nil)
	if resp.StatusCode != 201 {
		t.Fatalf("with a rejected section: %d %s", resp.StatusCode, body)
	}
	ee.request(t, "DELETE", resp.Header.Get("Location"), "", "", nil)

	// A viewer's receiver report of a stream it is not sent and of one it
	// is.
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{Engine: ee.engine, ListenAddr: "127.0.0.1:0",
		Codecs: DefaultReceiveCodecs()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	var ssrc atomic.Uint32
	pc.OnTrack(func(tr *webrtc.TrackRemote) { ssrc.CompareAndSwap(0, tr.SSRC()) })
	for _, k := range []webrtc.MediaKind{webrtc.MediaKindVideo, webrtc.MediaKindAudio} {
		if _, err := pc.AddTransceiver(k, webrtc.DirectionRecvOnly); err != nil {
			t.Fatal(err)
		}
	}
	ee.connect(t, pc, "/whep/live")
	waitFor(t, "a track", func() bool { return ssrc.Load() != 0 })
	rr, err := rtp.AppendRTCP(nil, &rtp.ReceiverReport{SSRC: 1, Reports: []rtp.ReceptionReport{
		{SSRC: ssrc.Load() + 1, FractionLost: 200}, {SSRC: ssrc.Load(), FractionLost: 7}}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the report", func() bool {
		_ = pc.WriteRTCP(rr)
		ee.srv.mu.Lock()
		defer ee.srv.mu.Unlock()
		for _, sess := range ee.srv.sessions {
			if sess.snd != nil && sess.snd.lost.Load() == 7 {
				return true
			}
		}
		return false
	})
}

// TestPushClientReports: a pushing client hears the server's reports of
// its own streams only, and a client already connected is not started
// again.
func TestPushClientReports(t *testing.T) {
	ev := newEnv(t, nil)
	m := loadTS(t, "testdata/h264_opus.ts")
	ready := make(chan struct{})
	cfg := ev.clientConfig()
	cfg.OnReady = func() { close(ready) }
	push, err := Push(cfg, ev.base+"/whip/cam", m.tracks)
	if err != nil {
		t.Fatal(err)
	}
	defer push.Close()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		feed(m, func(p *av.Packet) { _ = push.WritePacket(p) }, stop)
	}()
	defer func() {
		close(stop)
		<-done
	}()
	select {
	case <-ready:
	case <-time.After(waitTimeout):
		t.Fatal("not connected")
	}
	push.connected()
	var sess *session
	var ssrcs []uint32
	waitFor(t, "the server's tracks", func() bool {
		ev.srv.mu.Lock()
		for _, s := range ev.srv.sessions {
			sess = s
		}
		ev.srv.mu.Unlock()
		if sess == nil {
			return false
		}
		r := sess.rcv.Load()
		if r == nil {
			return false
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		ssrcs = ssrcs[:0]
		for _, st := range r.streams {
			if st.tr != nil {
				ssrcs = append(ssrcs, st.tr.SSRC())
			}
		}
		return len(ssrcs) > 0
	})
	reports := []rtp.ReceptionReport{{SSRC: ssrcs[0] + 1, FractionLost: 200}}
	for _, s := range ssrcs {
		reports = append(reports, rtp.ReceptionReport{SSRC: s, FractionLost: 7})
	}
	rr, err := rtp.AppendRTCP(nil, &rtp.ReceiverReport{SSRC: 1, Reports: reports})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the report", func() bool {
		_ = sess.pc.WriteRTCP(rr)
		return push.snd.lost.Load() == 7
	})
}
