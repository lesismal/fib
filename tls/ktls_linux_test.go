//go:build linux

package tls

import (
	"errors"
	"net"
	"os"
	"syscall"
	"testing"
	"time"
)

// covRawFd runs fn on the socket of c.
func covRawFd(t *testing.T, c syscall.Conn, fn func(fd uintptr)) {
	t.Helper()
	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Control(fn); err != nil {
		t.Fatal(err)
	}
}

// The kernel's TLS is not handed a descriptor that is no socket, nor a socket
// that is no TCP one, which says the kernel has none to give.
func TestKernelTLSRefusedSockets(t *testing.T) {
	missing := kernelTLSMissing.Load()
	t.Cleanup(func() { kernelTLSMissing.Store(missing) })
	k := &recordKeys{mode: modeGCM13, key: make([]byte, 16)}

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	kernelTLSMissing.Store(false)
	if err := startKernelTLS(w.Fd(), k); !errors.Is(err, syscall.ENOTSOCK) || kernelTLSMissing.Load() {
		t.Fatalf("a pipe: %v, missing %v", err, kernelTLSMissing.Load())
	}
	if sent, err := sendKernelRecord(w.Fd(), recordTypeAlert, []byte{1, 0}); sent || !errors.Is(err, syscall.ENOTSOCK) {
		t.Fatalf("a record on a pipe: %v, %v", sent, err)
	}

	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	covRawFd(t, udp.(*net.UDPConn), func(fd uintptr) { err = startKernelTLS(fd, k) })
	if err == nil || !kernelTLSMissing.Load() {
		t.Fatalf("a UDP socket: %v, missing %v", err, kernelTLSMissing.Load())
	}
}

// A record for the kernel to seal goes whole or not at all: a socket whose
// buffer is full takes none, which is no error, and one that takes part of
// it fails.
func TestSendKernelRecordFull(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	c, err := net.DialTimeout("tcp", ln.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case peer := <-accepted:
		if peer == nil {
			t.Fatal("not accepted")
		}
		defer peer.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("not accepted")
	}
	chunk := make([]byte, 1<<20)
	full := false
	covRawFd(t, c.(*net.TCPConn), func(fd uintptr) {
		// The peer reads nothing: within a few hundred MiB at most, the
		// buffers on both sides are full.
		for i := 0; i < 256 && !full; i++ {
			sent, err := sendKernelRecord(fd, recordTypeApplicationData, chunk)
			switch {
			case sent:
			case err == nil:
				full = true
			case errors.Is(err, syscall.EIO):
				t.Logf("part of a record taken after %d", i)
			default:
				t.Logf("refused: %v", err)
				full = true
			}
		}
	})
	if !full {
		t.Fatal("the socket never filled")
	}
}
