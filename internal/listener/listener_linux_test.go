//go:build linux

package listener

import (
	"strconv"
	"syscall"
	"testing"
)

// On Linux a UDP socket that sets SO_REUSEADDR may bind a port held by
// another that set it too, on the same address or a more specific one, and
// take its datagrams. The engine's fixed-port UDP socket does not set it, so
// such a socket is refused with EADDRINUSE.
func TestCreateUDPFixedPortNotSharedThroughReuseAddr(t *testing.T) {
	fd, err := CreateUDP(Options{Network: "udp4"}, "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	port := boundPort(t, fd)
	syscall.Close(fd)
	// The port the kernel chose, now bound as a fixed one.
	fd, err = CreateUDP(Options{Network: "udp4"}, "0.0.0.0:"+strconv.Itoa(port))
	if err != nil {
		t.Skip("the port was taken in between:", err)
	}
	defer syscall.Close(fd)
	for _, ip := range [][4]byte{{0, 0, 0, 0}, {127, 0, 0, 1}} {
		s, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM|syscall.SOCK_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		_ = syscall.SetsockoptInt(s, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
		err = syscall.Bind(s, &syscall.SockaddrInet4{Port: port, Addr: ip})
		syscall.Close(s)
		if err == nil {
			t.Errorf("a socket with SO_REUSEADDR bound %v:%d beside the engine's", ip, port)
		}
	}
}
