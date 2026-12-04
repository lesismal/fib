//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package arpc

import (
	"testing"

	fib "github.com/lesismal/fib"
)

// A message that is not a response is not decoded as one.
func TestParseResponseOfARequest(t *testing.T) {
	handler := NewHandler()
	c := newClient(DefaultCodec, handler)
	msg := NewMessage(CmdRequest, "/x", "body", 1, handler, DefaultCodec, nil)
	var rsp string
	if err := c.parseResponse(msg, &rsp); err != ErrInvalidRspMessage {
		t.Fatalf("parseResponse of a request = %v", err)
	}
}

// Clients still listed once Serve's engine has closed, whose connections
// ended without OnClose, are ended by Serve.
func TestServeEndsTheClientsLeft(t *testing.T) {
	s := NewServer()
	served := make(chan error, 1)
	go func() { served <- s.Serve(fib.DefaultConfig(), "127.0.0.1:0") }()
	waitArpc(t, "Serve to make its engine", func() bool { return s.Engine() != nil })
	left := newClient(DefaultCodec, s.Handler)
	s.mu.Lock()
	s.clients[left] = struct{}{}
	s.mu.Unlock()
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := recvArpc(t, served, "Serve to return"); err != nil {
		t.Fatal(err)
	}
	if clientState(left.state.Load()) != stateStopped {
		t.Fatal("the client left listed was not ended")
	}
}
