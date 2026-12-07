//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"errors"
	"testing"
)

// windowSettings returns a SETTINGS payload of n INITIAL_WINDOW_SIZE values,
// the last of which is last.
func windowSettings(n int, last uint32) []byte {
	settings := make([][2]uint32, n)
	for i := range settings {
		settings[i] = [2]uint32{uint32(h2SettingInitialWindowSize), uint32(1000 + i)}
	}
	settings[n-1][1] = last
	return h2AppendSettings(nil, settings...)[h2FrameHeaderLen:]
}

func newWindowTestConn(streams int) *h2ServerConn {
	sc := &h2ServerConn{peerWindow: h2DefaultWindow, streams: map[uint32]*h2ServerStream{}}
	for i := range streams {
		sc.streams[uint32(2*i+1)] = &h2ServerStream{sendWindow: h2DefaultWindow}
	}
	return sc
}

// TestH2SettingsWindowWalksOnce checks that a SETTINGS frame of many
// INITIAL_WINDOW_SIZE values walks the streams' windows once, rather than
// once per value, and leaves them as the last value says. It counts the
// windows visited rather than timing the walk, so a slow runner cannot fail
// it.
func TestH2SettingsWindowWalksOnce(t *testing.T) {
	const streams, values = 100, 2000
	var w h2PeerWindowSetting
	for _, v := range []uint32{1000, 2000, 7} {
		if err := w.note(v); err != nil {
			t.Fatal(err)
		}
	}
	windows := make([]int64, streams)
	for i := range windows {
		windows[i] = h2DefaultWindow
	}
	walks, visited := 0, 0
	peer := int64(h2DefaultWindow)
	err := w.apply(&peer, func(yield func(*int64) bool) {
		walks++
		for i := range windows {
			visited++
			if !yield(&windows[i]) {
				return
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if walks != 1 || visited != streams {
		t.Fatalf("%d walks visiting %d windows, want 1 visiting %d", walks, visited, streams)
	}
	if peer != 7 || windows[0] != 7 || windows[streams-1] != 7 {
		t.Fatalf("peer window %d, stream windows %d and %d, want 7", peer, windows[0], windows[streams-1])
	}

	// Through the server's SETTINGS handling, many values end as one does.
	for _, n := range []int{1, values} {
		sc := newWindowTestConn(streams)
		if err := sc.applySettingsLocked(windowSettings(n, 7)); err != nil {
			t.Fatal(err)
		}
		for id, st := range sc.streams {
			if sc.peerWindow != 7 || st.sendWindow != 7 {
				t.Fatalf("%d values: peer window %d, stream %d window %d, want 7", n, sc.peerWindow, id, st.sendWindow)
			}
		}
	}
}

// TestH2SettingsWindowOverflow checks that a value that would overflow a
// stream's window fails the frame even when a later value in it would not.
func TestH2SettingsWindowOverflow(t *testing.T) {
	var w h2PeerWindowSetting
	for _, v := range []uint32{h2MaxWindow, 10} {
		if err := w.note(v); err != nil {
			t.Fatal(err)
		}
	}
	peer, window := int64(h2DefaultWindow), int64(h2DefaultWindow+1)
	err := w.apply(&peer, func(yield func(*int64) bool) { yield(&window) })
	var ce *H2ConnError
	if !errors.As(err, &ce) || ce.Code != H2FlowControlError {
		t.Fatalf("got %v, want a FLOW_CONTROL_ERROR", err)
	}
	w = h2PeerWindowSetting{}
	if err := w.note(h2MaxWindow + 1); err == nil {
		t.Fatal("a value past the largest window was taken")
	}
	sc := newWindowTestConn(1)
	sc.streams[1].sendWindow = h2DefaultWindow + 1
	payload := h2AppendSettings(nil,
		[2]uint32{uint32(h2SettingInitialWindowSize), h2MaxWindow},
		[2]uint32{uint32(h2SettingInitialWindowSize), 10})[h2FrameHeaderLen:]
	if err := sc.applySettingsLocked(payload); err == nil {
		t.Fatal("an overflowing value was taken")
	}
	sc = newWindowTestConn(1)
	if err := sc.applySettingsLocked(payload); err != nil {
		t.Fatal(err)
	}
	if sc.peerWindow != 10 || sc.streams[1].sendWindow != 10 {
		t.Fatalf("peer window %d, stream window %d, want 10", sc.peerWindow, sc.streams[1].sendWindow)
	}
	// No value leaves the windows as they are.
	if err := sc.applySettingsLocked(nil); err != nil || sc.peerWindow != 10 {
		t.Fatalf("empty SETTINGS: %v, peer window %d", err, sc.peerWindow)
	}
}
