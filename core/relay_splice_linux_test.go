//go:build linux

package core

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

// A spliced relay carries an echo both ways, many times a pipe's size, and
// counts what it moved once the splices end.
func TestRelaySpliceEcho(t *testing.T) {
	up := upstream(t, func(c net.Conn) { _, _ = io.Copy(c, c) })
	addr, taken := relayProxy(t, RelayConfig{Splice: true}, up, nil)
	c := dialProxy(t, addr)
	r := takeRelayed(t, taken)
	<-r.up
	relayWait(t, "the client's reads to be spliced", func() bool { return r.client.flags.has(flagSplicing) })
	const total = 8 << 20
	payload := make([]byte, total)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	sendDone := make(chan error, 1)
	go func() {
		_, err := c.Write(payload)
		sendDone <- err
	}()
	got := make([]byte, total)
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatalf("echo: %v", err)
	}
	if err := <-sendDone; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("the echo differs from what was sent")
	}
	if n := r.relay.Bytes(RelayA); n != 0 {
		t.Fatalf("Bytes(A) %d while the splice runs, want it counted at its end", n)
	}
	c.Close()
	relayWait(t, "the splices to be counted", func() bool {
		return r.relay.Bytes(RelayA) == total && r.relay.Bytes(RelayB) == total
	})
}

// An upstream that ends after sending ends the client once all it sent has
// gone, what was still in the pipe included.
func TestRelaySpliceCloseKeepsThePipesBytes(t *testing.T) {
	const size = 16 << 20
	start := make(chan struct{})
	up := upstream(t, func(c net.Conn) {
		<-start
		_, _ = c.Write(make([]byte, size))
	})
	addr, taken := relayProxy(t, RelayConfig{Splice: true}, up, nil)
	c := dialProxy(t, addr)
	r := takeRelayed(t, taken)
	upConn := <-r.up
	relayWait(t, "the upstream's reads to be spliced", func() bool { return upConn.flags.has(flagSplicing) })
	close(start)
	// A slow start, so that the pipe fills and the end comes with bytes in it.
	time.Sleep(100 * time.Millisecond)
	n, err := io.Copy(io.Discard, c)
	if err != nil || n != size {
		t.Fatalf("read %d bytes (%v), want %d then the end", n, err, size)
	}
	relayWait(t, "the splice to be counted", func() bool { return r.relay.Bytes(RelayB) == size })
}
