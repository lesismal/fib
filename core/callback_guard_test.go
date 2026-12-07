//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import (
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// guardEngine starts an engine serving handler, with filter as its binding's
// Filter, and stops it when the test ends.
func guardEngine(t *testing.T, handler Handler, filter func(netip.AddrPort) bool) (*Engine, string) {
	t.Helper()
	engine, err := New(DefaultConfig(), Binding{Addr: "127.0.0.1:0", Handler: handler, Filter: filter})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := engine.LocalAddr()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	t.Cleanup(func() {
		engine.Stop()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after Stop")
		}
		_ = engine.Close()
	})
	return engine, addr.String()
}

// expectCut checks that the server ends the connection to addr without
// answering it.
func expectCut(t *testing.T, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		// A refused peer may be cut before the dial completes.
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = conn.Write([]byte("x"))
	n, err := conn.Read(make([]byte, 8))
	if err == nil {
		t.Fatalf("read %d bytes from a connection that should have been cut", n)
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("the connection was still open")
	}
}

// expectEcho checks that the server at addr still echoes.
func expectEcho(t *testing.T, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := echoOnce(conn, "still serving"); err != nil {
		t.Fatalf("the engine stopped serving: %v", err)
	}
}

// TestOnOpenPanicClosesOnlyThatConnection checks that a panic in OnOpen,
// which the event loop runs, closes that connection, with OnClose told why,
// and leaves the engine serving the next.
func TestOnOpenPanicClosesOnlyThatConnection(t *testing.T) {
	var opens atomic.Int32
	closed := make(chan error, 4)
	_, addr := guardEngine(t, HandlerFuncs{
		Open: func(*Connection) {
			if opens.Add(1) == 1 {
				panic("OnOpen test panic")
			}
		},
		Data:  func(c *Connection, b []byte) { _ = c.Send(b) },
		Close: func(_ *Connection, err error) { closed <- err },
	}, nil)
	expectCut(t, addr)
	select {
	case err := <-closed:
		if err == nil || !strings.Contains(err.Error(), "OnOpen test panic") {
			t.Fatalf("OnClose was given %v, want the panic", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the connection whose OnOpen panicked never closed")
	}
	expectEcho(t, addr)
}

// TestFilterPanicRefusesOnlyThatPeer checks that a Binding.Filter that
// panics refuses the peer it was asked about, and that the engine goes on
// accepting.
func TestFilterPanicRefusesOnlyThatPeer(t *testing.T) {
	var calls atomic.Int32
	var opens atomic.Int32
	_, addr := guardEngine(t, HandlerFuncs{
		Open: func(*Connection) { opens.Add(1) },
		Data: func(c *Connection, b []byte) { _ = c.Send(b) },
	}, func(netip.AddrPort) bool {
		if calls.Add(1) == 1 {
			panic("Filter test panic")
		}
		return true
	})
	expectCut(t, addr)
	expectEcho(t, addr)
	if n := opens.Load(); n != 1 {
		t.Fatalf("OnOpen ran %d times; want only the accepted peer opened", n)
	}
}

// TestDialDonePanicClosesOnlyThatConnection checks that a dial whose done
// panics, on the event loop, closes the connection it was handed, and that a
// later dial is served.
func TestDialDonePanicClosesOnlyThatConnection(t *testing.T) {
	_, addr := guardEngine(t, HandlerFuncs{Data: func(c *Connection, b []byte) { _ = c.Send(b) }}, nil)

	closed := make(chan error, 2)
	echoed := make(chan string, 1)
	client, err := New(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- client.Run() }()
	defer func() {
		client.Stop()
		select {
		case <-runDone:
		case <-time.After(10 * time.Second):
			t.Error("the client's Run did not return after Stop")
		}
		_ = client.Close()
	}()
	handler := HandlerFuncs{
		Data:  func(_ *Connection, b []byte) { echoed <- string(b) },
		Close: func(_ *Connection, err error) { closed <- err },
	}
	if err := client.DialWithHandler("tcp", addr, 3*time.Second, handler, func(c *Connection, err error) {
		if err != nil {
			t.Errorf("dial: %v", err)
			return
		}
		panic("dial done test panic")
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if err == nil || !strings.Contains(err.Error(), "dial done test panic") {
			t.Fatalf("OnClose was given %v, want the panic", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the connection whose dial done panicked never closed")
	}

	if err := client.DialWithHandler("tcp", addr, 3*time.Second, handler, func(c *Connection, err error) {
		if err != nil {
			t.Errorf("dial: %v", err)
			return
		}
		_ = c.Send([]byte("ping"))
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-echoed:
		if got != "ping" {
			t.Fatalf("echoed %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the client engine stopped serving after a done panicked")
	}
}
