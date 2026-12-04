//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package websocket

import (
	"bufio"
	"encoding/base64"
	"errors"
	"io"
	"net"
	stdhttp "net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
)

// A Connection over a transport that is neither a fib.Connection nor a
// Tunnel has no addresses, nothing pending and no OnWritable.
func TestConnectionOverAnotherTransport(t *testing.T) {
	transport := &fakeTransport{}
	c := &Connection{conn: transport}
	if c.RemoteAddr() != nil || c.pending() != 0 || c.Subprotocol() != "" {
		t.Fatal("a fake transport has an address, pending bytes or a subprotocol")
	}
	if c.pendingWriteLimit() != DefaultPendingWriteLimit {
		t.Fatalf("pendingWriteLimit %d", c.pendingWriteLimit())
	}
	if c.OnWritable(nil) || c.OnWritable(func(error) {}) {
		t.Fatal("OnWritable registered")
	}
	c.SetWriteBackpressure(true)
	m, err := NewPreparedMessage(Text, []byte("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if above, err := c.WritePreparedMessageNoWait(m); above || err != nil {
		t.Fatalf("WritePreparedMessageNoWait: %v, %v", above, err)
	}
	if above, err := c.WriteMessageNoWait(Ping, nil); above || err == nil {
		t.Fatalf("WriteMessageNoWait of a control opcode: %v, %v", above, err)
	}
	// A close frame went first: Abort keeps its code and reason.
	if err := c.Close(CloseNormal, "bye"); err != nil {
		t.Fatal(err)
	}
	c.Abort(nil)
	if s := c.closeState.Load(); s == nil || !s.aborted || s.code != CloseNormal || s.reason != "bye" {
		t.Fatalf("close state after Abort %+v", s)
	}
	if above, err := c.WritePreparedMessageNoWait(m); above || err == nil {
		t.Fatalf("WritePreparedMessageNoWait after close: %v, %v", above, err)
	}
}

// Close after an Abort that had not marked the close sent sends nothing.
func TestCloseAfterAbortState(t *testing.T) {
	transport := &fakeTransport{}
	c := &Connection{conn: transport}
	c.closeState.Store(&connectionCloseState{code: 1006, aborted: true})
	if err := c.Close(CloseNormal, ""); err != nil {
		t.Fatal(err)
	}
	if len(transport.frames) != 0 {
		t.Fatalf("sent %d frames", len(transport.frames))
	}
}

func TestBareLFWithoutLF(t *testing.T) {
	if bareLF([]byte("HTTP/1.1 101")) {
		t.Fatal("a head without LF has a bare LF")
	}
}

// An upgrade that comes after HandshakeTimeout ran out leaves the
// connection to the timeout.
func TestUpgradeAfterHandshakeTimeout(t *testing.T) {
	fired := make(chan struct{})
	timer := time.AfterFunc(time.Nanosecond, func() { close(fired) })
	select {
	case <-fired:
	case <-time.After(10 * time.Second):
		t.Fatal("the timer did not fire")
	}
	h := NewHandler(nil)
	state := &connectionState{handshake: &handshakeParser{timer: timer}}
	h.upgrade(nil, state, nil, nil, handshakeResult{}, nil)
	if state.upgraded() {
		t.Fatal("upgraded after the timeout")
	}
}

func TestExtendedConnectOnAnotherPath(t *testing.T) {
	config := DefaultConfig()
	config.Path = "/ws"
	h := NewHandlerWithConfig(config, nil)
	request := &stdhttp.Request{Method: stdhttp.MethodConnect, URL: &url.URL{Path: "/other"}, Header: stdhttp.Header{}}
	request.Header.Set(":protocol", "websocket")
	request.Header.Set("Sec-Websocket-Version", "13")
	if _, err := h.validateExtendedConnect(request); !errors.Is(err, errPathNotFound) {
		t.Fatalf("err %v", err)
	}
}

// A handshake that comes in pieces, to a server with no HandshakeTimeout
// whose Handler wants the request, is parsed as it arrives.
func TestHandshakeInPiecesWithoutTimeout(t *testing.T) {
	config := DefaultConfig()
	config.HandshakeTimeout = -1
	opened := make(chan struct{}, 1)
	u := startWebSocketServer(t, config, HandlerFuncs{Open: func(*Connection, *stdhttp.Request) { opened <- struct{}{} }})
	addr := strings.TrimSuffix(strings.TrimPrefix(u, "ws://"), "/ws")
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef"))
	if _, err := io.WriteString(conn, "GET /ws HTTP/1.1\r\nHost: test\r\nUpgrade: websocket\r\n"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // so that the server reads the first piece alone
	if _, err := io.WriteString(conn, "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: "+key+"\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := stdhttp.ReadResponse(bufio.NewReader(conn), &stdhttp.Request{Method: stdhttp.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != stdhttp.StatusSwitchingProtocols {
		t.Fatalf("status %d", response.StatusCode)
	}
	waitFor(t, opened, "OnOpen")
}

// SetWriteBackpressure and HoldReadsFor reach the connection under a
// WebSocket, on a server's own connection and on an upgraded one.
func TestSetWriteBackpressureBothKinds(t *testing.T) {
	for _, upgraded := range []bool{false, true} {
		addr, opened := flowServer(t, upgraded, nil)
		client := newClientRecorder()
		conn, _, err := NewDialer(startClientEngine(t), DefaultDialerConfig()).Go("ws://"+addr+"/ws", nil, client.handler()).Wait()
		if err != nil {
			t.Fatal(err)
		}
		ws := waitFor(t, opened, "OnOpen")
		if upgraded != (ws.Tunnel() != nil) {
			t.Fatalf("upgraded %v, tunnel %v", upgraded, ws.Tunnel() != nil)
		}
		ws.SetWriteBackpressure(false)
		ws.SetWriteBackpressure(true)
		ws.HoldReadsFor(fib.HoldRelay, true)
		ws.HoldReadsFor(fib.HoldRelay, false)
		if err := conn.WriteText("x"); err != nil {
			t.Fatal(err)
		}
		_ = conn.Close(CloseNormal, "")
	}
}

// elsewhere runs fn on a goroutine of its own once the engine has closed.
func TestElsewhereAfterEngineClosed(t *testing.T) {
	config := fib.DefaultConfig()
	config.Name = "ws-elsewhere-closed-test"
	engine, err := fib.New(config)
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run() }()
	conn, _ := liveConnection(t, engine)
	engine.Stop()
	select {
	case <-runDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	_ = engine.Close()
	ran := make(chan struct{})
	elsewhere(conn, func() { close(ran) })
	waitFor(t, ran, "fn")
}
