package httpflv

import (
	"bufio"
	"bytes"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/flv"
	"github.com/lesismal/fib/media/hub"
	"github.com/lesismal/fib/tlstest"
)

func TestPlayEndsWhileSubscribing(t *testing.T) {
	// A play whose first write fails, while its subscription is being
	// made, ends there.
	h := hub.New(hub.Config{})
	defer h.Close()
	tracks, _ := stream(t)
	pub, err := h.Publish("live/s", tracks, hub.PublishInfo{})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	addr := serve(t, Config{Hub: h, OnPlay: func(c *fibhttp.Context, _, _ string) error {
		_ = c.Conn.Close()
		return nil
	}}, nil)
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, _ = c.Write([]byte("GET /live/s.flv HTTP/1.1\r\nHost: x\r\n\r\n"))
	_ = c.SetReadDeadline(time.Now().Add(testTimeout))
	if line, err := bufio.NewReader(c).ReadString('\n'); err == nil && strings.HasPrefix(line, "HTTP/1.1 200") {
		t.Fatal("play went on:", line)
	}
	if subscribers(h, "live/s") != 0 {
		t.Fatal("subscription kept")
	}
}

func TestHTTP2FlowControlHolds(t *testing.T) {
	// An HTTP/2 player that stops reading is held back by flow control,
	// which reads as over the queue limit until the stream ends.
	serverTLS, clientTLS, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	h := hub.New(hub.Config{})
	defer h.Close()
	tracks, _ := stream(t)
	pub, err := h.Publish("live/s", tracks, hub.PublishInfo{})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	addr := serve(t, Config{Hub: h}, serverTLS)
	tr := &http.Transport{TLSClientConfig: clientTLS, ForceAttemptHTTP2: true,
		HTTP2: &http.HTTP2Config{MaxReceiveBufferPerStream: 64 << 10}}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: testTimeout}
	resp, err := client.Get("https://" + addr + "/live/s.flv")
	if err != nil {
		t.Fatal(err)
	}
	if resp.ProtoMajor != 2 {
		t.Fatal("not HTTP/2")
	}
	waitFor(t, func() bool { return subscribers(h, "live/s") == 1 })
	big := h264Key(100 << 10)
	for i := range 8 {
		pub.WritePacket(&av.Packet{Track: 0, Keyframe: true, DTS: time.Duration(i) * 40 * time.Millisecond,
			PTS: time.Duration(i) * 40 * time.Millisecond, Data: big})
	}
	_ = resp.Body.Close()
	waitFor(t, func() bool { return subscribers(h, "live/s") == 0 })
}

// h264Key returns an AVCC keyframe of n bytes.
func h264Key(n int) []byte {
	b := make([]byte, 4, n)
	nal := n - 4
	b[0], b[1], b[2], b[3] = byte(nal>>24), byte(nal>>16), byte(nal>>8), byte(nal)
	b = append(b, 0x65)
	return append(b, bytes.Repeat([]byte{1}, nal-1)...)
}

func TestPullStopsMidFeed(t *testing.T) {
	// A pull that is ending stops at the next tag, without an error.
	b, err := os.ReadFile("../flv/testdata/h264_aac.flv")
	if err != nil {
		t.Fatal(err)
	}
	tags := 0
	p := &Puller{dmx: flv.NewDemuxer(flv.DemuxerConfig{})}
	p.dec = flv.NewDecoder(flv.DecoderConfig{OnPacket: func(*av.Packet) { tags++ }})
	p.stop.Store(true)
	if err := p.feed(b); err != nil || tags != 0 {
		t.Fatal(err, tags)
	}
}
