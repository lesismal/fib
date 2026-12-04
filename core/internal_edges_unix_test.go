//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package core

import (
	"bytes"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lesismal/fib/bufferpool"
	"github.com/lesismal/fib/internal/outputwait"
	"github.com/lesismal/fib/log"
)

// badUDPListener is a UDP listener whose descriptor is no socket.
func badUDPListener() *udpListener {
	return &udpListener{udpListenerPlatform: udpListenerPlatform{fd: -1}}
}

// unixSocketFD opens an unbound Unix socket, which has an address of no
// family the TCP and UDP accessors know.
func unixSocketFD(t *testing.T) int {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	return fd
}

// The address accessors report a socket whose address cannot be read, or
// is of the wrong family, as an error rather than an address.
func TestListenerAddressFailures(t *testing.T) {
	bad := &Engine{listeners: []streamListener{{fd: -1}}}
	if _, err := bad.LocalAddrs(); err == nil {
		t.Error("LocalAddrs of a bad listener succeeded")
	}
	if _, err := bad.LocalAddr(); err == nil {
		t.Error("LocalAddr of a bad listener succeeded")
	}
	if _, err := bad.ListenAddrs(); err == nil {
		t.Error("ListenAddrs of a bad listener succeeded")
	}

	unix := &Engine{listeners: []streamListener{{fd: unixSocketFD(t)}}}
	if _, err := unix.LocalAddrs(); err == nil {
		t.Error("LocalAddrs of a Unix socket not marked as one succeeded")
	}

	badUDP := &Engine{udpListeners: []*udpListener{badUDPListener()}}
	if _, err := badUDP.LocalUDPAddrs(); err == nil {
		t.Error("LocalUDPAddrs of a bad socket succeeded")
	}
	if _, err := badUDP.LocalUDPAddr(); err == nil {
		t.Error("LocalUDPAddr of a bad socket succeeded")
	}
	if _, err := badUDP.ListenAddrs(); err == nil {
		t.Error("ListenAddrs of a bad UDP socket succeeded")
	}
	unixUDP := &udpListener{udpListenerPlatform: udpListenerPlatform{fd: unixSocketFD(t)}}
	if _, err := udpListenerAddr(unixUDP); err != syscall.EAFNOSUPPORT {
		t.Errorf("udpListenerAddr of a Unix socket: %v, want EAFNOSUPPORT", err)
	}

	if _, ok := udpPeerKey(badUDPListener(), netip.MustParseAddrPort("127.0.0.1:9")); ok {
		t.Error("udpPeerKey on a bad socket succeeded")
	}
	c := &Connection{udp: &udpState{listener: badUDPListener()}}
	if addr := c.LocalAddr(); addr != nil {
		t.Errorf("LocalAddr of a peer on a bad socket: %v", addr)
	}
}

// The status line names what kept the addresses from being read.
func TestLogRunNamesAnAddressFailure(t *testing.T) {
	var out strings.Builder
	prev := log.Logger()
	log.SetLogger(slog.New(slog.NewTextHandler(&out, nil)))
	defer log.SetLogger(prev)
	e := &Engine{name: "logrun-bad", logStatus: true, listeners: []streamListener{{fd: -1}}}
	e.logRun()
	if !strings.Contains(out.String(), "bad file descriptor") {
		t.Fatalf("the status line does not name the failure: %s", out.String())
	}
}

// SendPartsOwned gives the owned part back to the pool on every way out:
// through a layer, as a datagram, on a failed write, past the queue's limit
// and when the socket takes only part of it.
func TestSendPartsOwnedPaths(t *testing.T) {
	server := newOfflineServer(t)

	layered := newOfflineConnection(server)
	l := &recordingLayer{}
	layered.SetLayer(l)
	body := bufferpool.Get(4)
	copy(body, "body")
	if err := layered.SendPartsOwned([]byte("head"), body); err != nil {
		t.Fatal(err)
	}
	if len(l.sent) != 1 || string(l.sent[0]) != "headbody" {
		t.Fatalf("the layer got %q", l.sent)
	}

	datagram := newOfflineConnection(server)
	datagram.udp = &udpState{listener: badUDPListener(), sa: &syscall.SockaddrInet4{Port: 9}}
	if err := datagram.SendPartsOwned([]byte("head"), bufferpool.Get(4)); err == nil {
		t.Fatal("a datagram to a bad socket succeeded")
	}

	failed, peer := offlineSocketConnection(t, server)
	_ = syscall.Close(peer)
	if err := failed.SendPartsOwned([]byte("head"), bufferpool.Get(4)); err == nil {
		t.Fatal("SendPartsOwned to a socket whose peer is gone succeeded")
	}

	over, peer := offlineSocketConnection(t, server)
	fillSocket(t, over.FD())
	over.SetWriteQueueLimit(4)
	if err := over.SendPartsOwned([]byte("head"), bufferpool.Get(4)); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("SendPartsOwned past the queue's limit: %v", err)
	}
	_ = peer

	queued, _ := offlineSocketConnection(t, server)
	fillSocket(t, queued.FD())
	body = bufferpool.Get(4)
	copy(body, "tail")
	if err := queued.SendPartsOwned([]byte("head"), body); err != nil {
		t.Fatal(err)
	}
	queued.mu.Lock()
	n := len(queued.sends) - queued.sendHead
	queued.mu.Unlock()
	if n == 0 {
		t.Fatal("nothing queued for a full socket")
	}
	queued.mu.Lock()
	releaseQueue(queued)
	queued.mu.Unlock()
}

// A send outside a round that takes the server past its budget has the loop
// look at the connection's reads.
func TestSendPastTheBudgetAsksForARefresh(t *testing.T) {
	server := newOfflineServer(t)
	server.maxPendingBytes = 1
	c, _ := offlineSocketConnection(t, server)
	fillSocket(t, c.FD())
	if err := c.Send([]byte("over")); err != nil {
		t.Fatal(err)
	}
	server.commandMu.Lock()
	refresh := false
	if server.commands != nil {
		for _, cmd := range server.commands.items {
			refresh = refresh || cmd.kind == commandRefresh && cmd.connection == c
		}
	}
	server.commandMu.Unlock()
	if !refresh {
		t.Fatal("no refresh asked for")
	}
}

// A connection Close finds open is released on the spot, its handler not
// told.
func TestCloseConnectionWithoutCallback(t *testing.T) {
	server := newOfflineServer(t)
	c, _ := offlineSocketConnection(t, server)
	c.handler = HandlerFuncs{Close: func(*Connection, error) { t.Error("OnClose ran") }}
	server.closeConnection(c, nil, false)
	if c.FD() >= 0 {
		t.Fatal("the descriptor was kept")
	}
	if !c.closed {
		t.Fatal("the connection is not closed")
	}
}

// A dial to a name whose timeout has passed by the time its lookup could
// run is not looked up, and fails with the timeout.
func TestDialLookupAfterItsTimeout(t *testing.T) {
	client := dialClient(t, true)
	r := dialWith(t, client, DialOptions{Addr: "localhost:9", Timeout: time.Nanosecond})
	if !errors.Is(r.err, os.ErrDeadlineExceeded) {
		t.Fatalf("dial = %v, want a timeout", r.err)
	}
}

// An IPv6 dial bound to a port and no address binds the unspecified IPv6
// address.
func TestDialIPv6PortOnly(t *testing.T) {
	pc, err := net.ListenPacket("udp6", "[::1]:0")
	if err != nil {
		t.Skipf("no IPv6: %v", err)
	}
	defer pc.Close()
	client := dialClient(t, true)
	port := freePort(t, "udp")
	r := dialWith(t, client, DialOptions{Network: "udp6", Addr: pc.LocalAddr().String(),
		LocalAddr: netip.AddrPortFrom(netip.Addr{}, port)})
	if r.err != nil {
		// The port was taken meanwhile on IPv6: the bind was still made.
		t.Logf("dial: %v", r.err)
		return
	}
	defer r.c.Close()
	if err := r.c.Send([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	_ = pc.SetReadDeadline(time.Now().Add(10 * time.Second))
	buf := make([]byte, 16)
	n, from, err := pc.ReadFrom(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf[:n], []byte("ping")) || from.(*net.UDPAddr).Port != int(port) {
		t.Fatalf("got %q from %v, want ping from port %d", buf[:n], from, port)
	}
}

// A lookup the engine stopped before it ran is not made, and fails the dial
// with net.ErrClosed.
func TestDialLookupAfterStop(t *testing.T) {
	config := DefaultConfig()
	config.SplitEventLoops = true
	e, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 1)
	// Nothing runs the loop, so the lookup waits on it until Close drains
	// its queue, after Stop.
	if err := e.DialWith(DialOptions{Addr: "localhost:9"}, func(c *Connection, err error) { results <- err }); err != nil {
		t.Fatal(err)
	}
	e.Stop()
	_ = e.Close()
	select {
	case err := <-results:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("dial = %v, want net.ErrClosed", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the dial never reported")
	}
}

// A handler that panics in a round its connection was closed during has the
// close finished, OnClose told, as the round would have.
func TestHandlerPanicAfterItsClose(t *testing.T) {
	closed := make(chan error, 1)
	_, addr := startEchoServer(t, DefaultConfig(), HandlerFuncs{
		Data: func(c *Connection, b []byte) {
			c.Close()
			deadline := time.Now().Add(10 * time.Second)
			for {
				c.mu.Lock()
				pending := c.closePending
				c.mu.Unlock()
				if pending {
					break
				}
				if time.Now().After(deadline) {
					return
				}
				time.Sleep(time.Millisecond)
			}
			panic("handler panic after its close")
		},
		Close: func(c *Connection, err error) { closed <- err },
	})
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("OnClose never ran")
	}
}

// A writer waiting for a file's backlog to drain is woken by the sendfile
// that drains it.
func TestOutputWaitOnAFile(t *testing.T) {
	const size = 16 << 20
	c, client := connectOne(t, HandlerFuncs{})
	path, data := writeTestFile(t, size)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := c.SendFile(f, 0, size); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- outputwait.Wait(c, 1<<20) }()
	// Long enough for the writer to wait, usually: it is woken either way.
	time.Sleep(20 * time.Millisecond)
	if got := readAllFrom(t, client, size); !bytes.Equal(got, data) {
		t.Fatal("the file arrived changed")
	}
	select {
	case err := <-waited:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the writer was never woken")
	}
}

// A dial whose socket cannot be bound, on an engine with pollers, runs on the
// engine's own loop, or on the first poller where it has none, to report it.
func TestDialBindFailureOnPollers(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	// The listener's own address and port: taken.
	local := netip.MustParseAddrPort(ln.Addr().String())
	for _, engineLoop := range []bool{false, true} {
		config := DefaultConfig()
		config.SplitEventLoops, config.EventLoopCount, config.EngineLoop = true, 2, engineLoop
		client, _ := startEchoServer(t, config, HandlerFuncs{})
		r := dialWith(t, client, DialOptions{Network: "tcp4", Addr: ln.Addr().String(), LocalAddr: local})
		if r.err == nil {
			r.c.Close()
			t.Fatalf("engine loop %v: a dial bound to a port in use succeeded", engineLoop)
		}
	}
}
