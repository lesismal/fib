//go:build linux

package core

import (
	"fmt"
	"syscall"
	"testing"
	"time"
)

// TestAcceptExhausted checks that the clients queued on a listener while
// the process could open no more descriptors are accepted once it can again,
// with no other client arriving to wake the listener: its accepts failed
// with EMFILE and left them in the backlog, and the listener is
// edge-triggered, so without a retry they would wait there for good.
func TestAcceptExhausted(t *testing.T) {
	if testing.Short() {
		t.Skip("lowers the process's descriptor limit")
	}
	for _, pollers := range []int{0, 2} {
		t.Run(fmt.Sprintf("pollers=%d", pollers), func(t *testing.T) {
			config := DefaultConfig()
			config.SplitEventLoops = pollers > 0
			config.EventLoopCount = pollers
			opened := make(chan struct{}, 16)
			server, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{
				Open: func(*Connection) { opened <- struct{}{} },
			}})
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
			// The clients' sockets are opened first: connecting needs no
			// descriptor, accepting does.
			const clients = 4
			var socks []int
			t.Cleanup(func() {
				for _, s := range socks {
					syscall.Close(s)
				}
			})
			for range clients {
				s, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
				if err != nil {
					t.Fatal(err)
				}
				socks = append(socks, s)
			}
			restore := limitDescriptors(t)
			to := &syscall.SockaddrInet4{Port: addr.Port, Addr: [4]byte{127, 0, 0, 1}}
			for _, s := range socks {
				if err := syscall.Connect(s, to); err != nil {
					restore()
					t.Fatal(err)
				}
			}
			// The loop tries to accept them, and fails for want of
			// descriptors.
			time.Sleep(100 * time.Millisecond)
			n := len(opened)
			restore()
			if n != 0 {
				t.Skipf("%d connections were accepted under the lowered limit", n)
			}
			deadline := time.After(5 * time.Second)
			for i := range clients {
				select {
				case <-opened:
				case <-deadline:
					t.Fatalf("%d of %d queued connections accepted once descriptors were free again", i, clients)
				}
			}
		})
	}
}

// limitDescriptors lowers the soft descriptor limit so that the process
// can open no more: every number below the lowest free one is taken, and a
// filler takes that one. The returned function puts the limit back, and is
// run by Cleanup too.
func limitDescriptors(t *testing.T) (restore func()) {
	t.Helper()
	var old syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &old); err != nil {
		t.Fatal(err)
	}
	filler, err := syscall.Open("/dev/null", syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	done := false
	restore = func() {
		if done {
			return
		}
		done = true
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &old); err != nil {
			t.Error(err)
		}
		syscall.Close(filler)
	}
	t.Cleanup(restore)
	limit := old
	limit.Cur = uint64(filler + 1)
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		restore()
		t.Skipf("cannot lower the descriptor limit: %v", err)
	}
	if fd, err := syscall.Open("/dev/null", syscall.O_RDONLY|syscall.O_CLOEXEC, 0); err == nil {
		syscall.Close(fd)
		restore()
		t.Skip("a descriptor could still be opened")
	}
	return restore
}
