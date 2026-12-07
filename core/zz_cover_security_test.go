//go:build linux

package core

import (
	"net"
	"net/netip"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lesismal/fib/internal/sys"
)

// The accept loop goes on past an error Linux reports for one connection
// (accept(2): the pending network errors, to be treated like EAGAIN), so that
// the clients queued behind it are still accepted on an edge-triggered
// listener. The error is made real: the listener's descriptor is first a UDP
// socket, whose accept fails with EOPNOTSUPP, one of them, and is then
// replaced, under the loop, by a listening socket with a client queued.
func TestAcceptGoesOnPastRetryableErrors(t *testing.T) {
	udp, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(udp)
	if _, _, err := sys.AcceptSocket(udp); err != syscall.EOPNOTSUPP || !acceptRetryable(err) {
		t.Fatalf("accept on a UDP socket: %v, want the retryable EOPNOTSUPP", err)
	}

	ln, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(ln)
	if err := syscall.Bind(ln, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Listen(ln, 8); err != nil {
		t.Fatal(err)
	}
	sa, err := syscall.Getsockname(ln)
	if err != nil {
		t.Fatal(err)
	}
	port := sa.(*syscall.SockaddrInet4).Port
	client, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), backendDeadline)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	want, err := netip.ParseAddrPort(client.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}

	// The filter sees each connection accepted and refuses it, so that the
	// engine, which runs no loop here, keeps none.
	var mu sync.Mutex
	var seen []netip.AddrPort
	e := &Engine{listeners: []streamListener{{fd: udp, network: "tcp", filter: func(p netip.AddrPort) bool {
		mu.Lock()
		seen = append(seen, p)
		mu.Unlock()
		return false
	}}}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.acceptConnections(udp)
	}()
	time.Sleep(20 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("the accept loop stopped at a retryable error")
	default:
	}
	if err := syscall.Dup3(ln, udp, syscall.O_CLOEXEC); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(backendDeadline):
		// Make it fail with EBADF, which ends it.
		syscall.Close(udp)
		<-done
		t.Fatal("the accept loop did not end once the queue was empty")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || seen[0] != want {
		t.Fatalf("accepted %v, want the queued client %v", seen, want)
	}
}
