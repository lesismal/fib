//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package core

import (
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// panicHangupHandler is an echo whose OnHangup panics, the first time only,
// and whose first OnData waits until it is let go, so the peer's leaving
// finds a round running.
type panicHangupHandler struct {
	HandlerFuncs
	hangups atomic.Int32
}

func (h *panicHangupHandler) OnHangup(*Connection) {
	if h.hangups.Add(1) == 1 {
		panic("OnHangup test panic")
	}
}

// TestOnHangupPanicClosesOnlyThatConnection checks that a panic in OnHangup,
// which the event loop runs, closes that connection once its round is done,
// and leaves the engine serving the next.
func TestOnHangupPanicClosesOnlyThatConnection(t *testing.T) {
	waiting, release := make(chan struct{}, 1), make(chan struct{})
	closed := make(chan error, 4)
	var datas atomic.Int32
	h := &panicHangupHandler{}
	h.Data = func(c *Connection, b []byte) {
		if datas.Add(1) == 1 {
			waiting <- struct{}{}
			select {
			case <-release:
			case <-time.After(5 * time.Second):
			}
			return
		}
		_ = c.Send(b)
	}
	h.Close = func(_ *Connection, err error) { closed <- err }
	_, addr := guardEngine(t, h, nil)

	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write([]byte("wait")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("OnData never ran")
	}
	_ = conn.Close()
	deadline := time.Now().Add(5 * time.Second)
	for h.hangups.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if h.hangups.Load() == 0 {
		t.Fatal("OnHangup never ran")
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the connection whose OnHangup panicked never closed")
	}
	expectEcho(t, addr)
}
