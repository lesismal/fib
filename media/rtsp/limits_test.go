package rtsp

import (
	"strconv"
	"strings"
	"testing"

	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/hub"
)

// TestSetupEscapedTrackID checks that a SETUP whose track is named with
// an escaped '=' (the path unescapes it, the raw URL keeps it) is refused
// with a 400 rather than panicking on the URL.
func TestSetupEscapedTrackID(t *testing.T) {
	h := hub.New(hub.Config{})
	base, _, _ := serve(t, ServerConfig{Hub: h})
	pub := publishHub(t, h, "live/s")
	defer pub.Close()
	r := dialRaw(t, base)
	expect(t, r.do(MethodSetup, base+"live/s/trackID%3D0", "Transport: RTP/AVP/TCP;unicast"), StatusBadRequest)
	// The connection still serves.
	expect(t, r.do(MethodSetup, base+"live/s/trackID=0", "Transport: RTP/AVP/TCP;unicast"), StatusOK)
}

// TestSessionStreamsCap checks that one session sets up at most
// maxSessionStreams streams, whether recording an ANNOUNCE or playing.
func TestSessionStreamsCap(t *testing.T) {
	h := hub.New(hub.Config{})
	base, _, _ := serve(t, ServerConfig{Hub: h})

	tracks := make([]*av.Track, maxSessionStreams+1)
	for i := range tracks {
		tracks[i] = testTracks(t)[1]
	}
	pub, err := h.Publish("many", tracks, hub.PublishInfo{})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	p := dialRaw(t, base)
	for i := 0; i < maxSessionStreams; i++ {
		expect(t, p.do(MethodSetup, base+"many/trackID="+strconv.Itoa(i), "Transport: RTP/AVP/TCP;unicast"), StatusOK)
	}
	expect(t, p.do(MethodSetup, base+"many/trackID="+strconv.Itoa(maxSessionStreams), "Transport: RTP/AVP/TCP;unicast"), StatusNotEnoughBandwidth)

	var sdp strings.Builder
	sdp.WriteString("v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=x\r\nt=0 0\r\n")
	for i := 0; i <= maxSessionStreams; i++ {
		sdp.WriteString("m=audio 0 RTP/AVP 0\r\na=control:streamid=" + strconv.Itoa(i) + "\r\n")
	}
	r := dialRaw(t, base)
	expect(t, r.do(MethodAnnounce, base+"rec", "Content-Type: application/sdp", "Body: "+sdp.String()), StatusNotEnoughBandwidth)
}

// TestDigestNonceBoundToConn checks that Digest credentials taken on one
// connection are refused on another while their nonce is still fresh.
func TestDigestNonceBoundToConn(t *testing.T) {
	h := hub.New(hub.Config{})
	pub := publishHub(t, h, "s")
	defer pub.Close()
	base, _, _ := serve(t, ServerConfig{Hub: h, Password: func(path, user string) (string, bool) { return "pw", user == "u" }})
	r := dialRaw(t, base)
	resp := r.do(MethodDescribe, base+"s")
	expect(t, resp, StatusUnauthorized)
	a, ok := newClientAuth("u", "pw", resp.Header.Values("WWW-Authenticate"))
	if !ok {
		t.Fatal(resp.Header)
	}
	authz := "Authorization: " + a.authorization(MethodDescribe, base+"s")
	expect(t, r.do(MethodDescribe, base+"s", authz), StatusOK)
	// The same credentials, replayed on another connection.
	r2 := dialRaw(t, base)
	resp = r2.do(MethodDescribe, base+"s", authz)
	expect(t, resp, StatusUnauthorized)
	if v := resp.Header.Get("WWW-Authenticate"); strings.Contains(strings.ToLower(v), "stale") {
		t.Fatal("a replayed nonce reported stale:", v)
	}
	// The connection's own challenge is answered.
	a2, _ := newClientAuth("u", "pw", resp.Header.Values("WWW-Authenticate"))
	expect(t, r2.do(MethodDescribe, base+"s", "Authorization: "+a2.authorization(MethodDescribe, base+"s")), StatusOK)
}
