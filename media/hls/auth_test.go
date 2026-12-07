//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package hls

import (
	"errors"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/hub"
)

// TestHandlerAuthorizesEveryRequest: the hub's OnSubscribe decides every
// playlist and file request, not only the one that starts the Muxer, and
// the playlists carry the query that was authorized on to the URIs they
// name.
func TestHandlerAuthorizesEveryRequest(t *testing.T) {
	var calls atomic.Int64
	hb := hub.New(hub.Config{OnSubscribe: func(path string, info hub.SubscribeInfo) error {
		calls.Add(1)
		if path != "live/s" || info.Protocol != "hls" || !info.Remote.IsValid() {
			return errors.New("bad info")
		}
		for _, kv := range strings.Split(info.Query, "&") {
			if kv == "token=ok" {
				return nil
			}
		}
		return errors.New("no token")
	}})
	defer hb.Close()
	h := NewHandler(HandlerConfig{Hub: hb})
	base := serve(t, h) + "/live/s/"
	pub, write := publish(t, hb, "live/s", []*av.Track{h264Track(t), aacTrack(t)})
	defer pub.Close()

	// Refused before any Muxer runs.
	if code := statusOf(t, base+"index.m3u8"); code != 404 || h.Muxer("live/s") != nil {
		t.Fatal(code)
	}
	calls.Store(0)
	got := start(t, h, base+"index.m3u8?token=ok&_HLS_msn=1", "live/s")
	write(4100 * time.Millisecond)
	if code := <-got; code != 200 {
		t.Fatal(code)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("the request that started the Muxer was asked about %d times", n)
	}
	resp, body := get(t, "GET", base+"index.m3u8?token=ok&_HLS_msn=1")
	if resp.StatusCode != 200 || !strings.Contains(body, "\nmedia.m3u8?token=ok\n") || calls.Load() != 2 {
		t.Fatal(resp.StatusCode, calls.Load(), body)
	}
	// The Muxer runs now; still every request is asked about.
	for _, url := range []string{"index.m3u8", "media.m3u8", "media.m3u8?token=bad", "index.m3u8?format=fmp4"} {
		if code := statusOf(t, base+url); code != 404 {
			t.Fatal(url, code)
		}
	}
	_, body = get(t, "GET", base+"media.m3u8?token=ok&format=fmp4")
	var files []string
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "#EXT-X-MAP:URI=\"") {
			line = strings.TrimSuffix(strings.TrimPrefix(line, "#EXT-X-MAP:URI=\""), "\"")
		} else if line == "" || line[0] == '#' {
			continue
		}
		files = append(files, line)
	}
	if len(files) < 2 {
		t.Fatal(body)
	}
	for _, f := range files {
		name, query, ok := strings.Cut(f, "?")
		if !ok || query != "token=ok" {
			t.Fatal("the query not carried, or format with it:", f)
		}
		if code := statusOf(t, base+f); code != 200 {
			t.Fatal(f, code)
		}
		// The file without the token, or with another, is refused.
		if code := statusOf(t, base+name); code != 404 {
			t.Fatal(name, code)
		}
		if code := statusOf(t, base+name+"?token=bad"); code != 404 {
			t.Fatal(name, code)
		}
	}
}

// TestCarriedQuery: a playlist's query goes on without the _HLS_
// parameters, to files without format too, and what a URI may not hold
// is escaped.
func TestCarriedQuery(t *testing.T) {
	for _, tc := range []struct {
		raw          string
		media, files string
	}{
		{"", "", ""},
		{"token=a%2Fb", "token=a%2Fb", "token=a%2Fb"},
		{"_HLS_msn=3&_HLS_part=1", "", ""},
		{"format=ts&t=1&_HLS_msn=3", "format=ts&t=1", "t=1"},
		{"format&&t=1", "format&t=1", "t=1"},
		{"a=\"b\"\n#x <y>", "a=%22b%22%0A%23x%20%3Cy%3E", "a=%22b%22%0A%23x%20%3Cy%3E"},
	} {
		if got := carriedQuery(tc.raw, false); got != tc.media {
			t.Errorf("%q: media %q, want %q", tc.raw, got, tc.media)
		}
		if got := carriedQuery(tc.raw, true); got != tc.files {
			t.Errorf("%q: files %q, want %q", tc.raw, got, tc.files)
		}
	}
}

// TestMuxerSessionUnguessable: a Muxer's session, in every file name it
// serves, is 128 random bits rather than a time and a counter.
func TestMuxerSessionUnguessable(t *testing.T) {
	seen := map[string]bool{}
	for range 64 {
		s := NewMuxer(Config{}).Session()
		if len(s) != 32 || strings.Trim(s, "0123456789abcdef") != "" || seen[s] {
			t.Fatal(s)
		}
		seen[s] = true
	}
}

// TestHandlerPlayWaitMuxers: Muxers PlayWait started for streams without
// a publisher outlive their requests, so they are bounded by
// MaxPlayWaiters too; streams with one are not.
func TestHandlerPlayWaitMuxers(t *testing.T) {
	hb := hub.New(hub.Config{})
	defer hb.Close()
	h := NewHandler(HandlerConfig{Hub: hb, PlayWait: time.Hour, MaxPlayWaiters: 2})
	base := serve(t, h) + "/"
	addr := strings.TrimPrefix(strings.TrimSuffix(base, "/"), "http://")
	for i := range 2 {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		_, _ = conn.Write([]byte("GET /s" + strconv.Itoa(i) + "/index.m3u8 HTTP/1.1\r\nHost: x\r\n\r\n"))
		until(t, "not waiting", func() bool { return h.playWaiters.Load() == 1 })
		conn.Close()
		until(t, "waiter kept", func() bool { return h.playWaiters.Load() == 0 })
	}
	// No waiter now, but two Muxers waiting for a publisher.
	if code := statusOf(t, base+"s2/index.m3u8"); code != 503 || h.Muxer("s2") != nil {
		t.Fatal(code)
	}
	pub, write := publish(t, hb, "live", []*av.Track{aacTrack(t)})
	defer pub.Close()
	got := start(t, h, base+"live/index.m3u8", "live")
	write(2100 * time.Millisecond)
	if code := <-got; code != 200 {
		t.Fatal(code)
	}
	// A Muxer that has its publisher no longer counts.
	pub0, write0 := publish(t, hb, "s0", []*av.Track{aacTrack(t)})
	defer pub0.Close()
	write0(2100 * time.Millisecond)
	until(t, "s0 not started", func() bool { return !h.Muxer("s0").unstarted() })
	got = start(t, h, base+"s3/index.m3u8", "s3")
	pub3, write3 := publish(t, hb, "s3", []*av.Track{aacTrack(t)})
	defer pub3.Close()
	write3(2100 * time.Millisecond)
	select {
	case code := <-got:
		if code != 200 {
			t.Fatal(code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("s3 not answered")
	}
}
