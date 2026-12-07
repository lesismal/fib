//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package websocket

import (
	"errors"
	"math"
	stdhttp "net/http"
	"strings"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	epollhttp "github.com/lesismal/fib/http"
)

func TestResolveWriteQueueLimit(t *testing.T) {
	for _, tc := range []struct {
		name                string
		configured, message int64
		want                writeQueueLimit
	}{
		{"default of the default message size", 0, 16 << 20, writeQueueLimit{bytes: 32 << 20}},
		{"default floor", 0, 64 << 10, writeQueueLimit{bytes: 4 << 20}},
		{"default at the floor", 0, 2 << 20, writeQueueLimit{bytes: 4 << 20}},
		{"default past the floor", 0, 3 << 20, writeQueueLimit{bytes: 6 << 20}},
		{"default does not overflow", 0, math.MaxInt64, writeQueueLimit{bytes: math.MaxInt64}},
		{"explicit", 1 << 20, 16 << 20, writeQueueLimit{bytes: 1 << 20, explicit: true}},
		{"negative", -1, 16 << 20, writeQueueLimit{}},
	} {
		if got := resolveWriteQueueLimit(tc.configured, tc.message); got != tc.want {
			t.Errorf("%s: resolveWriteQueueLimit(%d, %d) = %+v, want %+v", tc.name, tc.configured, tc.message, got, tc.want)
		}
	}
	// A limit that leaves the connection alone, or no connection, is a no-op.
	writeQueueLimit{}.apply(nil)
	writeQueueLimit{bytes: 1}.apply(nil)
}

// queueLimitServer serves config with an engine whose MaxWriteQueueBytes is
// engineLimit, served directly or upgraded over HTTP/1.1, and sends each
// connection's send-queue limit, read once its OnOpen has run open, to the
// returned channel. open, if not nil, runs first in OnOpen.
func queueLimitServer(t *testing.T, config Config, engineLimit int64, upgraded bool, open func(*Connection)) (string, <-chan int64) {
	t.Helper()
	limits := make(chan int64, 1)
	handler := HandlerFuncs{
		Open: func(c *Connection, _ *stdhttp.Request) {
			if open != nil {
				open(c)
			}
			// Read from another goroutine: the limit is the connection's
			// own, whoever looks.
			go func() { limits <- underlying(c).WriteQueueLimit() }()
		},
	}
	ws := NewHandlerWithConfig(config, handler)
	var binding fib.Handler = ws
	if upgraded {
		binding = epollhttp.NewHandler(epollhttp.HandlerFunc(func(c *epollhttp.Context) { _, _ = ws.Upgrade(c, nil) }))
	}
	engineConfig := fib.DefaultConfig()
	engineConfig.MaxWriteQueueBytes = engineLimit
	server, err := fib.New(engineConfig, fib.Binding{Addr: "127.0.0.1:0", Handler: binding})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := server.LocalAddr()
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- server.Run() }()
	t.Cleanup(func() {
		server.Stop()
		<-runDone
		_ = server.Close()
	})
	return addr.String(), limits
}

// underlying is the fib.Connection a WebSocket's frames go through: its own,
// or the one its tunnel runs on.
func underlying(c *Connection) *fib.Connection {
	if conn := c.NetConn(); conn != nil {
		return conn
	}
	return c.Tunnel().Conn()
}

// Every connection a ServerHandler serves, directly or upgraded over
// HTTP/1.1, gets Config.MaxWriteQueueBytes, or its default, before OnOpen.
func TestServerWriteQueueLimit(t *testing.T) {
	small := DefaultConfig()
	small.MaxMessageBytes = 64 << 10
	explicit := DefaultConfig()
	explicit.MaxWriteQueueBytes = 1 << 20
	none := DefaultConfig()
	none.MaxWriteQueueBytes = -1
	override := func(c *Connection) { underlying(c).SetWriteQueueLimit(123456) }
	for _, tc := range []struct {
		name        string
		config      Config
		engineLimit int64
		open        func(*Connection)
		want        int64
	}{
		{"default", DefaultConfig(), 0, nil, 32 << 20},
		{"default floor", small, 0, nil, 4 << 20},
		{"explicit", explicit, 0, nil, 1 << 20},
		{"negative leaves none", none, 0, nil, 0},
		{"negative leaves the engine's", none, 2 << 20, nil, 2 << 20},
		{"default keeps the engine's", DefaultConfig(), 2 << 20, nil, 2 << 20},
		{"explicit replaces the engine's", explicit, 2 << 20, nil, 1 << 20},
		{"OnOpen overrides", explicit, 0, override, 123456},
	} {
		for _, upgraded := range []bool{false, true} {
			name := tc.name
			if upgraded {
				name += "/upgraded"
			}
			t.Run(name, func(t *testing.T) {
				addr, limits := queueLimitServer(t, tc.config, tc.engineLimit, upgraded, tc.open)
				conn, _ := dialWebSocket(t, addr)
				defer conn.Close()
				if got := waitFor(t, limits, "OnOpen"); got != tc.want {
					t.Fatalf("WriteQueueLimit %d, want %d", got, tc.want)
				}
			})
		}
	}
}

// A server that goes on sending to a client that never reads has the
// connection closed with ErrSendQueueFull once the default limit is passed,
// and never holds more than the limit for it.
func TestServerWriteQueueLimitClosesStalledPeer(t *testing.T) {
	config := DefaultConfig()
	config.MaxMessageBytes = 64 << 10 // a default limit of 4 MiB
	const limit = 4 << 20
	opened := make(chan *Connection, 1)
	closed := make(chan error, 1)
	addr := strings.TrimSuffix(strings.TrimPrefix(startWebSocketServer(t, config, HandlerFuncs{
		Open:  func(c *Connection, _ *stdhttp.Request) { opened <- c },
		Close: func(_ *Connection, _ uint16, _ string, err error) { closed <- err },
	}), "ws://"), "/ws")
	conn, _ := dialWebSocket(t, addr)
	defer conn.Close()
	ws := waitFor(t, opened, "OnOpen")
	if got := ws.NetConn().WriteQueueLimit(); got != limit {
		t.Fatalf("WriteQueueLimit %d, want %d", got, limit)
	}

	payload := make([]byte, 64<<10)
	deadline := time.Now().Add(20 * time.Second)
	var sent int64
	var err error
	// At most 1 GiB: far past the limit and any socket buffer, so a send
	// that is never refused fails the test rather than filling memory.
	for i := 0; i < 1<<14 && time.Now().Before(deadline); i++ {
		if err = ws.WriteMessage(Binary, payload); err != nil {
			break
		}
		sent += int64(len(payload))
		if p := ws.pending(); p > limit {
			t.Fatalf("%d bytes queued, past the %d limit", p, limit)
		}
	}
	if err == nil {
		t.Fatalf("%d bytes sent to a peer that reads nothing, and no send was refused", sent)
	}
	if !errors.Is(err, fib.ErrSendQueueFull) {
		t.Fatalf("the refused send reported %v", err)
	}
	if closeErr := waitFor(t, closed, "OnClose"); !errors.Is(closeErr, fib.ErrSendQueueFull) {
		t.Fatalf("OnClose heard %v, want ErrSendQueueFull", closeErr)
	}
	t.Logf("%d bytes sent before the queue was full", sent)
}

// An extended CONNECT over HTTP/2 shares its connection with other streams:
// the WebSocket's limit is not set on it.
func TestServerWriteQueueLimitLeavesHTTP2Alone(t *testing.T) {
	config := DefaultConfig()
	config.MaxWriteQueueBytes = 1 << 20
	limits := make(chan int64, 1)
	ws := NewHandlerWithConfig(config, HandlerFuncs{
		Open: func(c *Connection, _ *stdhttp.Request) {
			if c.NetConn() != nil {
				t.Error("an HTTP/2 tunnel has a NetConn")
			}
			if c.Tunnel().QueueConnection() != nil {
				t.Error("an HTTP/2 tunnel has a QueueConnection")
			}
			limits <- c.Tunnel().Conn().WriteQueueLimit()
		},
	})
	addr := serveHTTP(t, func(c *epollhttp.Context) { _, _ = ws.Upgrade(c, nil) })
	c, _ := dialH2(t, addr)
	c.headers(1, false, ":method", "CONNECT", ":protocol", "websocket", ":scheme", "http",
		":path", "/ws", ":authority", "test", "sec-websocket-version", "13")
	if got := waitFor(t, limits, "OnOpen"); got != 0 {
		t.Fatalf("the HTTP/2 connection's WriteQueueLimit is %d, want none", got)
	}
}

// A Dialer's connections get DialerConfig.MaxWriteQueueBytes, or its
// default, before OnOpen, which can override it.
func TestDialerWriteQueueLimit(t *testing.T) {
	url := startWebSocketServer(t, DefaultConfig(), echoServerHandler())
	small := DefaultDialerConfig()
	small.MaxMessageBytes = 64 << 10
	explicit := DefaultDialerConfig()
	explicit.MaxWriteQueueBytes = 1 << 20
	none := DefaultDialerConfig()
	none.MaxWriteQueueBytes = -1
	for _, tc := range []struct {
		name   string
		config DialerConfig
		open   func(*Connection)
		want   int64
	}{
		{"default", DefaultDialerConfig(), nil, 32 << 20},
		{"default floor", small, nil, 4 << 20},
		{"explicit", explicit, nil, 1 << 20},
		{"negative", none, nil, 0},
		{"OnOpen overrides", explicit, func(c *Connection) { c.NetConn().SetWriteQueueLimit(123456) }, 123456},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := HandlerFuncs{Open: func(c *Connection, _ *stdhttp.Request) {
				if tc.open != nil {
					tc.open(c)
				}
			}}
			conn, _, err := NewDialer(startClientEngine(t), tc.config).Go(url, nil, handler).Wait()
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Abort(nil)
			if got := conn.NetConn().WriteQueueLimit(); got != tc.want {
				t.Fatalf("WriteQueueLimit %d, want %d", got, tc.want)
			}
		})
	}
}
