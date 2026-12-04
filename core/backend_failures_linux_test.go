//go:build linux

package core

import (
	"errors"
	"net"
	"syscall"
	"testing"
	"time"
)

// backendDeadline bounds every wait in these tests.
const backendDeadline = 10 * time.Second

// A backend that cannot wait on one of its listeners is closed again, and
// the failure reported; a listener every poller shares falls back to a plain
// registration when an exclusive one is refused, and reports a refusal of
// that too.
func TestOpenBackendFailures(t *testing.T) {
	e := &Engine{listeners: []streamListener{{fd: -1, spread: true}, {fd: -1}}}
	if err := e.openBackend(); err == nil {
		t.Fatal("openBackend with a bad listener succeeded")
	}

	ok := &Engine{}
	if err := ok.openBackend(); err != nil {
		t.Fatal(err)
	}
	defer ok.closeBackend()
	// An epoll instance refuses itself, exclusive or not.
	if err := ok.watchListener(streamListener{fd: ok.epollFD, shared: true}); err != syscall.EINVAL {
		t.Fatalf("watchListener of the instance itself: %v, want EINVAL", err)
	}

	// A UDP socket that cannot be watched for room has nothing wait for it.
	var w udpWaiters
	bad := &Engine{epollFD: -1}
	if w.wait(bad, 0, udpToken(0), false, func() { t.Error("a waiter ran") }) {
		t.Fatal("wait reported a watch the backend refused")
	}
}

// A poller whose wait fails ends its loop with the error, and stops the
// engine with it.
func TestPollerWaitFailureStopsTheEngine(t *testing.T) {
	config := DefaultConfig()
	config.SplitEventLoops, config.EventLoopCount = true, 2
	e, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	p := e.pollers[0]
	real := p.epollFD
	p.epollFD = -1
	runDone := make(chan error, 1)
	go func() { runDone <- e.Run() }()
	select {
	case err := <-runDone:
		if err != syscall.EBADF {
			t.Errorf("Run = %v, want EBADF", err)
		}
	case <-time.After(backendDeadline):
		e.Stop()
		t.Fatal("Run did not return after a poller's wait failed")
	}
	p.epollFD = real
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}

// pipeEpoll returns an epoll instance watching the read end of a pipe, and
// the write end, which makes it ready.
func pipeEpoll(t *testing.T) (epfd, w int) {
	t.Helper()
	var fds [2]int
	if err := syscall.Pipe2(fds[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		t.Fatal(err)
	}
	epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(fds[0])}
	if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, fds[0], &ev); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		syscall.Close(fds[0])
		syscall.Close(fds[1])
	})
	return epfd, fds[1]
}

// writeLater makes the pipe readable once the waiter has had time to park.
func writeLater(w int) {
	go func() {
		time.Sleep(20 * time.Millisecond)
		_, _ = syscall.Write(w, []byte{1})
	}()
}

// A waiter whose relay cannot be armed gives it up and waits in epoll_wait,
// and one whose relay cannot be disarmed after a wake-up gives it up from the
// next wait on, keeping the events it took.
func TestEpollWaiterGivesUpItsRelay(t *testing.T) {
	events := make([]syscall.EpollEvent, 8)

	t.Run("arm", func(t *testing.T) {
		epfd, w := pipeEpoll(t)
		defer syscall.Close(epfd)
		waiter := newEpollWaiter(epfd)
		if waiter == nil {
			t.Fatal("no waiter")
		}
		waiter.relay = -1
		writeLater(w)
		done := make(chan int, 1)
		go func() {
			n, _ := waiter.wait(epfd, events)
			done <- n
		}()
		select {
		case n := <-done:
			if n != 1 || waiter.file != nil {
				t.Fatalf("wait = %d events, relay kept %v", n, waiter.file != nil)
			}
		case <-time.After(backendDeadline):
			t.Fatal("wait did not return once the pipe was readable")
		}
	})

	t.Run("disarm", func(t *testing.T) {
		epfd, w := pipeEpoll(t)
		waiter := newEpollWaiter(epfd)
		if waiter == nil {
			t.Fatal("no waiter")
		}
		poll := waiter.poll
		waiter.poll = func(fd uintptr) bool {
			if !poll(fd) {
				return false
			}
			// Gone from under the relay: disarming it fails.
			syscall.Close(epfd)
			return true
		}
		writeLater(w)
		done := make(chan int, 1)
		go func() {
			n, _ := waiter.wait(epfd, events)
			done <- n
		}()
		select {
		case n := <-done:
			if n != 1 || waiter.file != nil {
				t.Fatalf("wait = %d events, relay kept %v", n, waiter.file != nil)
			}
		case <-time.After(backendDeadline):
			t.Fatal("wait did not return once the pipe was readable")
		}
	})
}

// A dialed socket the backend refuses is closed, and the dial fails with the
// refusal, as is one that cannot be opened at all.
func TestConnectRegistrationFailures(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	sa := &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}, Port: port}
	e := &Engine{epollFD: -1}
	if _, _, err := e.connectSocket(&dialRequest{network: "tcp", family: syscall.AF_INET, sa: sa}); err != syscall.EBADF {
		t.Errorf("connectSocket on a bad backend: %v, want EBADF", err)
	}
	d := &dialRequest{network: "udp", family: syscall.AF_INET, sa: sa, raddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port}}
	if _, _, err := e.connectSocket(d); err != syscall.EBADF {
		t.Errorf("connectSocket of UDP on a bad backend: %v, want EBADF", err)
	}
	if _, _, err := e.connectSocket(&dialRequest{network: "tcp", family: 12345, sa: sa}); err == nil {
		t.Error("connectSocket of an unknown family succeeded")
	}
}

// Close reports a descriptor it failed to close: a poller's backend, a
// listener or a UDP socket.
func TestCloseReportsDescriptorFailures(t *testing.T) {
	// Each descriptor is closed here and its number taken from the engine,
	// so that the engine's own close fails rather than closing one reused
	// meanwhile.
	for name, spoil := range map[string]func(e *Engine){
		"poller": func(e *Engine) {
			p := e.pollers[0]
			syscall.Close(p.epollFD)
			p.epollFD = -1
		},
		"listener": func(e *Engine) {
			syscall.Close(e.listeners[0].fd)
			e.listeners[0].fd = -1
		},
		"udp": func(e *Engine) {
			syscall.Close(e.udpListeners[0].fd)
			e.udpListeners[0].fd = -1
		},
	} {
		config := DefaultConfig()
		config.SplitEventLoops, config.EventLoopCount, config.EngineLoop = true, 1, true
		e, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}},
			Binding{Network: "udp", Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
		if err != nil {
			t.Fatal(err)
		}
		if len(e.listeners) != 1 || len(e.udpListeners) != 1 {
			t.Fatalf("%d listeners and %d UDP sockets, want one each", len(e.listeners), len(e.udpListeners))
		}
		spoil(e)
		if err := e.Close(); !errors.Is(err, syscall.EBADF) {
			t.Errorf("%s: Close = %v, want EBADF", name, err)
		}
	}
}

// A connection the engine's loop accepts for a poller whose queue has closed
// is closed, and its slot given back.
func TestAcceptForAClosedPoller(t *testing.T) {
	config := DefaultConfig()
	config.SplitEventLoops, config.EventLoopCount, config.EngineLoop = true, 2, true
	e, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	addr, err := e.LocalAddr()
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range e.pollers {
		p.commandMu.Lock()
		p.commandsClosed = true
		p.commandMu.Unlock()
	}
	conn, err := net.DialTimeout("tcp", addr.String(), backendDeadline)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Nothing runs the engine: the test is its loop.
	e.acceptConnections(e.listeners[0].fd)
	_ = conn.SetReadDeadline(time.Now().Add(backendDeadline))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("the connection a closed poller could not take was served")
	}
	if n := e.accepted.open.Load(); n != 0 {
		t.Fatalf("%d connections counted, want 0", n)
	}
}

// A poller that cannot open a socket beside its engine's fails to open, as
// does the engine's set of pollers with it.
func TestPollerOpenFailures(t *testing.T) {
	config := DefaultConfig()
	config.SplitEventLoops, config.EventLoopCount = true, 1

	spread := &Engine{pollersListen: true, listeners: []streamListener{{fd: -1, spread: true, network: "tcp"}}}
	if err := (&Engine{parent: spread}).open(config, nil); err == nil {
		t.Error("a poller opened beside a bad listener")
	}
	if err := spread.openPollers(config); err == nil {
		t.Error("pollers opened beside a bad listener")
	}

	first := &Engine{udpListeners: []*udpListener{{udpListenerPlatform: udpListenerPlatform{fd: -1}, network: "udp"}}}
	udp := &Engine{pollersListen: true, udpSpread: true, pollers: []*Engine{first}}
	if err := (&Engine{parent: udp}).open(config, nil); err == nil {
		t.Error("a poller opened beside a bad UDP socket")
	}
}
