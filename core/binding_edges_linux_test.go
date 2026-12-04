//go:build linux

package core

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

// A spread group of a binding's pollers is offered a selector, whether or
// not one attaches.
func TestBalanceOffersThePollersGroup(t *testing.T) {
	var mu sync.Mutex
	var groups [][]int
	attachBalancerHook = func(g []int) {
		mu.Lock()
		groups = append(groups, append([]int(nil), g...))
		mu.Unlock()
	}
	t.Cleanup(func() { attachBalancerHook = nil })
	config := pollerConfig("balance-offered", 2)
	config.ReusePort, config.BalanceReusePort = true, true
	server, _ := startEchoServer(t, config, echoHandler())
	mu.Lock()
	n := len(groups)
	mu.Unlock()
	if n != 1 {
		t.Fatalf("%d groups offered, want 1", n)
	}
	if _, err := server.AddBinding(Binding{Addr: "127.0.0.1:0", Handler: echoHandler()}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(groups) != 2 || len(groups[1]) != 2 {
		t.Fatalf("groups offered %v, want a second of two sockets", groups)
	}
}

// A binding added once the engine has begun to shut down is refused, its
// sockets closed.
func TestAddBindingWhileShuttingDown(t *testing.T) {
	server, _ := startEchoServer(t, pollerConfig("add-shutting-down", 2), echoHandler())
	server.beginShutdown()
	if _, err := server.AddBinding(Binding{Addr: "127.0.0.1:0", Handler: echoHandler()}); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("AddBinding while shutting down: %v, want net.ErrClosed", err)
	}
}

// A binding whose sockets a loop can no longer take is refused, and the
// sockets meant for the loops after it closed.
func TestAddBindingToAClosedLoop(t *testing.T) {
	server, _ := startEchoServer(t, pollerConfig("add-closed-loop", 2), echoHandler())
	p := server.pollers[0]
	// Once the loop runs, what is handed to it goes through its queue.
	deadline := time.Now().Add(10 * time.Second)
	for {
		p.loopMu.Lock()
		owned := p.loopOwned
		p.loopMu.Unlock()
		if owned {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the poller's loop never ran")
		}
		time.Sleep(time.Millisecond)
	}
	p.commandMu.Lock()
	p.commandsClosed = true
	p.commandMu.Unlock()
	if _, err := server.AddBinding(Binding{Addr: "127.0.0.1:0", Handler: echoHandler()}); !errors.Is(err, errLoopClosed) {
		t.Fatalf("AddBinding with a loop closed: %v, want errLoopClosed", err)
	}
}
