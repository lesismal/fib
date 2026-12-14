package utp

import (
	"io"
	"net"
	"testing"

	"github.com/lesismal/fib"
)

// benchEngine starts an engine for a benchmark, as startEngine does for a
// test.
func benchEngine(b *testing.B) *fib.Engine {
	b.Helper()
	cfg := fib.DefaultConfig()
	cfg.LogSettings = false
	e, err := fib.New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Run() }()
	b.Cleanup(func() {
		e.Stop()
		<-done
		_ = e.Close()
	})
	return e
}

// benchEcho serves the sockets, echoing every connection until its peer's FIN.
func benchEcho(s net.Listener) {
	for {
		c, err := s.Accept()
		if err != nil {
			return
		}
		go func() {
			_, _ = io.Copy(c, c)
			_ = c.(*Conn).CloseWrite()
			_, _ = c.Read(make([]byte, 1))
			_ = c.Close()
		}()
	}
}

// BenchmarkThroughput measures what a uTP connection carries over the
// loopback in bulk: 64 KiB written on a connection whose peer echoes it, and
// read back.
func BenchmarkThroughput(b *testing.B) {
	e := benchEngine(b)
	srv, err := Listen(e, "udp4", "127.0.0.1:0", Config{})
	if err != nil {
		b.Fatal(err)
	}
	go benchEcho(srv)
	defer srv.Close()
	c, err := Dial(e, srv.Addr().String(), Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	const burst = 64 << 10
	payload := make([]byte, burst)
	read := make([]byte, burst)
	b.SetBytes(burst)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.Write(payload); err != nil {
			b.Fatal(err)
		}
		if _, err := io.ReadFull(c, read); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkWritePacket measures one 1200-byte packet's cost to a connection
// whose peer drains it: the header, the queuing and the send that the engine
// makes per packet.
func BenchmarkWritePacket(b *testing.B) {
	e := benchEngine(b)
	srv, err := Listen(e, "udp4", "127.0.0.1:0", Config{})
	if err != nil {
		b.Fatal(err)
	}
	go func() {
		c, err := srv.Accept()
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, c)
	}()
	defer srv.Close()
	c, err := Dial(e, srv.Addr().String(), Config{SendBuffer: 1 << 20, RecvBuffer: 1 << 20})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	payload := make([]byte, 1200)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.Write(payload); err != nil {
			b.Fatal(err)
		}
	}
}
