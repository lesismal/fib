//go:build linux

package udpbatch

import (
	"fmt"
	"syscall"
	"testing"
)

// benchUDPSockets returns a receiving socket and a sending one connected to
// it, both on the loopback, as the GRO test makes them.
func benchUDPSockets(b *testing.B) (rfd, sfd int, to *syscall.SockaddrInet4) {
	b.Helper()
	var err error
	rfd, err = syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { syscall.Close(rfd) })
	if err := syscall.Bind(rfd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		b.Fatal(err)
	}
	sa, err := syscall.Getsockname(rfd)
	if err != nil {
		b.Fatal(err)
	}
	sfd, err = syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { syscall.Close(sfd) })
	if err := syscall.Connect(sfd, sa); err != nil {
		b.Fatal(err)
	}
	return rfd, sfd, sa.(*syscall.SockaddrInet4)
}

// BenchmarkSendBatch measures sending datagrams to one socket, a run of
// equal-size ones going as one UDP_SEGMENT message where the kernel takes
// it: 1, 8, 16 and 32 datagrams of 1200 bytes, segmented and one a message.
func BenchmarkSendBatch(b *testing.B) {
	for _, n := range []int{1, 8, 16, 32} {
		for _, segment := range []bool{true, false} {
			name := fmt.Sprintf("datagrams=%d", n)
			if segment {
				name += "/gso"
			} else {
				name += "/sendmmsg"
			}
			b.Run(name, func(b *testing.B) {
				_, sfd, to := benchUDPSockets(b)
				datagrams := make([][]byte, n)
				for i := range datagrams {
					datagrams[i] = make([]byte, 1200)
				}
				was := gsoOff.Load()
				gsoOff.Store(!segment)
				b.Cleanup(func() { gsoOff.Store(was) })
				b.SetBytes(int64(1200 * n))
				b.ReportAllocs()
				for b.Loop() {
					if sent, err := Send(sfd, to, datagrams); err != nil || sent != n {
						b.Fatalf("sent %d of %d: %v", sent, n, err)
					}
				}
			})
		}
	}
}

// BenchmarkRecvGRO measures one read of a GRO message: 16 datagrams of 1200
// bytes sent as one segmented message arrive as one read, split into the
// segments the batch reports.
func BenchmarkRecvGRO(b *testing.B) {
	const count = 16
	rfd, sfd, to := benchUDPSockets(b)
	if !EnableGRO(rfd) {
		b.Skip("the kernel does not take UDP_GRO")
	}
	datagrams := make([][]byte, count)
	for i := range datagrams {
		datagrams[i] = make([]byte, 1200)
	}
	// A batch is timed per batch: the read is one, and its segments are the
	// datagrams of the send.
	batch := New()
	b.SetBytes(int64(1200 * count))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if sent, err := Send(sfd, to, datagrams); err != nil || sent != count {
			b.Fatalf("sent %d of %d: %v", sent, count, err)
		}
		for {
			got, _, err := batch.Recv(rfd, 1, false)
			if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
				continue
			}
			if err != nil {
				b.Fatal(err)
			}
			if got == 0 {
				continue
			}
			if segs := batch.Segments(0); segs != count {
				b.Fatalf("%d segments, want %d", segs, count)
			}
			break
		}
	}
}
