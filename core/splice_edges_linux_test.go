//go:build linux

package core

import (
	"errors"
	"io"
	"net"
	"syscall"
	"testing"
	"time"
)

// offlineSpliceJob joins src to dst in a live splice through a pipe of its
// own, as SpliceTo would, with read recording how the source's side ended.
func offlineSpliceJob(t *testing.T, src, dst *Connection, read chan<- error) *spliceJob {
	t.Helper()
	pipe, err := openSplicePipe()
	if err != nil {
		t.Fatal(err)
	}
	j := &spliceJob{src: src, dst: dst, pipe: pipe, dstHeld: true, begun: true, left: 1 << 20,
		cb: Splice{Begin: func() int64 { return 1 << 20 }, Read: func(_ int64, err error) { read <- err }}}
	j.refs.Store(2)
	j.live.Store(true)
	// The job's failure closes the destination, whose last round tells its
	// handler.
	src.handler, dst.handler = HandlerFuncs{}, HandlerFuncs{}
	src.mu.Lock()
	src.ensureDeadlinesLocked().spliceOut = j
	src.mu.Unlock()
	dst.mu.Lock()
	dst.ensureDeadlinesLocked().spliceIn = j
	dst.mu.Unlock()
	return j
}

// readEnd waits for how a splice's source side ended.
func readEnd(t *testing.T, read <-chan error) error {
	t.Helper()
	select {
	case err := <-read:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("Read was never called")
		return nil
	}
}

// The source's state edges of a splice: a round with no splice reads for
// OnData, a wait on a failed job reports it, a destination's close drops a
// job not handed out yet, and a source that ends at its peer's end, or
// whose socket fails, fails the job with it.
func TestSpliceSourceEdges(t *testing.T) {
	server := newOfflineServer(t)

	c := newOfflineConnection(server)
	if more, err := c.spliceRound(); !more || err != nil {
		t.Fatalf("spliceRound with no splice = %v, %v", more, err)
	}
	if got := c.spliceWait(&spliceJob{dst: newOfflineConnection(server), err: io.EOF}); got != spliceFailed {
		t.Fatalf("spliceWait on a failed job = %d", got)
	}
	idle := newOfflineConnection(server)
	idle.deadlines = &connectionDeadlines{spliceIn: &spliceJob{}}
	idle.mu.Lock()
	idle.dropSpliceInLocked(nil)
	idle.mu.Unlock()
	if idle.deadlines.spliceIn != nil {
		t.Fatal("a job not handed out was kept")
	}

	read := make(chan error, 1)
	src, dst := newOfflineConnection(server), newOfflineConnection(server)
	offlineSpliceJob(t, src, dst, read)
	src.endSpliceOnClose(io.EOF)
	if err := readEnd(t, read); err != io.ErrUnexpectedEOF {
		t.Fatalf("a source that ended early: Read got %v", err)
	}
}

// A source whose socket fails mid-splice ends the round with the failure.
func TestSpliceSourceSocketFailure(t *testing.T) {
	server := newOfflineServer(t)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := syscall.Connect(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}, Port: port}); err != nil {
		syscall.Close(fd)
		t.Fatal(err)
	}
	peer, err := ln.Accept()
	if err != nil {
		syscall.Close(fd)
		t.Fatal(err)
	}
	// A reset, rather than an end, of the source's stream.
	_ = peer.(*net.TCPConn).SetLinger(0)
	peer.Close()
	if err := syscall.SetNonblock(fd, true); err != nil {
		t.Fatal(err)
	}
	src := newOfflineConnection(server)
	src.handler = HandlerFuncs{}
	src.fd.Store(int32(fd))
	t.Cleanup(func() {
		if fd := src.fd.Swap(-1); fd >= 0 {
			_ = syscall.Close(int(fd))
		}
	})
	dst := newOfflineConnection(server)
	read := make(chan error, 1)
	offlineSpliceJob(t, src, dst, read)
	// The reset takes a moment to arrive over loopback.
	deadline := time.Now().Add(10 * time.Second)
	for {
		more, err := src.spliceRound()
		if err != nil {
			if more || !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("spliceRound = %v, %v; want ECONNRESET", more, err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the reset never reached the splice")
		}
		time.Sleep(time.Millisecond)
	}
	if err := readEnd(t, read); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("Read got %v, want ECONNRESET", err)
	}
}

// A destination whose pipe ends before what it was said to hold fails its
// flush; a splice the engine has no pipe for is refused.
func TestSpliceDestinationEdges(t *testing.T) {
	server := newOfflineServer(t)
	dst, _ := offlineSocketConnection(t, server)
	var fds [2]int
	if err := syscall.Pipe2(fds[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fds[0])
	syscall.Close(fds[1])
	dst.deadlines = &connectionDeadlines{spliceIn: &spliceJob{pipe: splicePipe{r: fds[0], w: -1}, inPipe: 5}}
	dst.mu.Lock()
	progress, err := dst.flushSpliceLocked()
	dst.mu.Unlock()
	if progress || err != io.ErrUnexpectedEOF {
		t.Fatalf("flush of an ended pipe = %v, %v", progress, err)
	}
	dst.deadlines = nil

	src, _ := offlineSocketConnection(t, server)
	pool := &server.splicePipes
	pool.mu.Lock()
	open := pool.open
	pool.open = maxSplicePipes
	pool.mu.Unlock()
	defer func() {
		pool.mu.Lock()
		pool.open = open
		pool.mu.Unlock()
	}()
	if err := src.SpliceTo(dst, Splice{Begin: func() int64 { return 1 }}); err != ErrSpliceBusy {
		t.Fatalf("SpliceTo with every pipe taken: %v, want ErrSpliceBusy", err)
	}
}
