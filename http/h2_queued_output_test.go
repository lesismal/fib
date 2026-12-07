//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"bytes"
	"fmt"
	"net"
	stdhttp "net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/internal/outputwait"
	"github.com/lesismal/fib/sidepool"
)

// A client whose windows let every response go at once, as h2load's 1 GiB
// ones do, but which reads slower than the server writes, has no more than
// h2MaxQueuedOutput of the connection's whole responses framed and queued for
// its socket at a time: the rest of each body waits in its stream as the
// handler's own array, rather than all of them being copied into the
// connection's queue at once. Each arrives whole once the client reads.
//
// The reads give up once nothing has arrived for h2StallLimit, rather than at
// the connection's deadline, and a failure then says what the server's side
// holds and whether the whole process stalled; see h2StallReport. Windows CI
// run 47382493757 found the client reading nothing 47.7s after the dial, its
// 30s deadline having fired 17.7s late, with the server's loop waiting for
// completions and no worker running.
func TestH2QueuedOutputIsBoundedByTheSocket(t *testing.T) {
	if outputwait.Queued == nil {
		t.Skip("no queue to measure on this backend")
	}
	probe := startSchedProbe(t)
	const size = 8 << 20
	whole := bytes.Repeat([]byte("0123456789abcdef"), size/16)
	var conn atomic.Pointer[fib.Connection]
	var served atomic.Pointer[h2ServerConn]
	addr := serve(t, NewHandler(HandlerFunc(func(c *Context) {
		conn.Store(c.Conn)
		if c.stream != nil {
			served.Store(c.stream.sc)
		}
		_ = c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Body: whole})
	})))
	tc := dialH2(t, addr, [2]uint32{uint32(h2SettingInitialWindowSize), h2MaxWindow})
	pc := &progressConn{Conn: tc.c, idle: h2StallLimit}
	tc.c = pc
	const streams = 4
	defer func() {
		if !t.Failed() {
			return
		}
		var got []string
		for i := range streams {
			if st := tc.streams[uint32(1+2*i)]; st != nil {
				got = append(got, fmt.Sprintf("stream %d: %d of %d bytes, done %v", 1+2*i, len(st.body), size, st.done))
			}
		}
		t.Logf("client: %s; %s", strings.Join(got, ", "), pc)
		t.Log(h2StallReport(served.Load(), probe))
	}()
	tc.write(h2AppendWindowUpdate(nil, 0, h2MaxWindow-h2DefaultWindow))
	for i := range streams {
		tc.headers(uint32(1+2*i), true, get("/")...)
	}

	// Nothing is read for a while, so the socket fills and the rest of what
	// the server would send waits on its side.
	var most int64
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if c := conn.Load(); c != nil {
			most = max(most, outputwait.Queued(c))
		}
	}
	if most == 0 {
		t.Fatal("nothing waited for the socket; the test measures nothing")
	}
	if most > h2MaxQueuedOutput {
		t.Fatalf("%d bytes waited for the socket at most, want no more than %d", most, h2MaxQueuedOutput)
	}

	for i := range streams {
		if _, body := tc.response(uint32(1 + 2*i)); !bytes.Equal(body, whole) {
			t.Fatalf("stream %d: got %d bytes, want the %d sent", 1+2*i, len(body), len(whole))
		}
	}
}

// h2StallLimit is how long a test's client goes without a byte from the
// server before it gives up on it.
const h2StallLimit = 10 * time.Second

// progressConn gives each Read a deadline of its own, idle from when it
// begins, so that a server that stops sending fails the read once it has sent
// nothing for that long, however long the whole exchange takes. It records
// how late a deadline that fired did so, which is how long the process
// itself went unscheduled rather than the server silent.
type progressConn struct {
	net.Conn
	idle     time.Duration
	reads    int
	bytes    int64
	deadline time.Time
	late     time.Duration
	failed   error
}

func (c *progressConn) Read(b []byte) (int, error) {
	c.deadline = time.Now().Add(c.idle)
	_ = c.Conn.SetReadDeadline(c.deadline)
	n, err := c.Conn.Read(b)
	c.reads++
	c.bytes += int64(n)
	if err != nil && c.failed == nil {
		c.failed = err
		c.late = time.Since(c.deadline)
	}
	return n, err
}

func (c *progressConn) String() string {
	s := fmt.Sprintf("%d bytes in %d reads", c.bytes, c.reads)
	if c.failed != nil {
		s += fmt.Sprintf("; the read failed with %v, %v past its %v deadline", c.failed, c.late.Round(time.Millisecond), c.idle)
	}
	return s
}

// schedProbe measures how late a goroutine that sleeps schedProbeTick at a
// time wakes. A late wake-up of seconds means the whole process went
// unscheduled, as a runner short of CPU leaves it, which a server that stops
// on its own does not do: it tells the one from the other.
type schedProbe struct {
	worst atomic.Int64
	at    atomic.Int64
	start time.Time
	stop  chan struct{}
	done  chan struct{}
}

const schedProbeTick = 50 * time.Millisecond

// startSchedProbe starts a probe that runs until the test ends.
func startSchedProbe(t *testing.T) *schedProbe {
	p := &schedProbe{start: time.Now(), stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		timer := time.NewTimer(schedProbeTick)
		defer timer.Stop()
		for {
			due := time.Now().Add(schedProbeTick)
			select {
			case <-p.stop:
				return
			case <-timer.C:
				if late := time.Since(due); int64(late) > p.worst.Load() {
					p.worst.Store(int64(late))
					p.at.Store(int64(time.Since(p.start)))
				}
				timer.Reset(schedProbeTick)
			}
		}
	}()
	t.Cleanup(func() {
		close(p.stop)
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			t.Error("the scheduling probe did not stop within 5s")
		}
	})
	return p
}

func (p *schedProbe) String() string {
	return fmt.Sprintf("the longest the process went unscheduled: %v, %v into the test",
		time.Duration(p.worst.Load()).Round(time.Millisecond), time.Duration(p.at.Load()).Round(time.Millisecond))
}

// h2StallReport says what an HTTP/2 connection's server side waits on, for a
// test whose client stopped hearing from it: the connection's own state, what
// its socket has queued, the shared pools its notifications and flushes run
// on, which a task left without a worker would show as queued with none
// running, and how long the process itself went unscheduled.
func h2StallReport(sc *h2ServerConn, probe *schedProbe) string {
	var b strings.Builder
	if sc == nil {
		b.WriteString("server: no HTTP/2 connection was served")
	} else {
		sc.lock()
		pending, waiting := 0, 0
		for _, st := range sc.sendQueue[sc.sendHead:] {
			if st != nil {
				waiting++
				pending += len(st.pending)
			}
		}
		fmt.Fprintf(&b, "server: closed %v, goAway %v, %d streams open, %d waiting to send %d bytes, window %d, outputFull %v, drainArmed %v, flushPending %v",
			sc.closed, sc.goAway, len(sc.streams), waiting, pending, sc.sendWindow, sc.outputFull, sc.drainArmed, sc.flushPending.Load())
		sc.unlock()
		if outputwait.Queued != nil && sc.conn != nil {
			fmt.Fprintf(&b, "; socket queue %d bytes, %d unsent", outputwait.Queued(sc.conn), outputwait.Unsent(sc.conn))
		}
	}
	for _, pool := range []struct {
		name string
		pool interface {
			Queued() (int, int)
			Workers() int
		}
	}{{"notify", sidepool.Notify()}, {"flush", sidepool.Flush()}} {
		queued, _ := pool.pool.Queued()
		fmt.Fprintf(&b, "; sidepool %s: %d queued, %d workers", pool.name, queued, pool.pool.Workers())
	}
	fmt.Fprintf(&b, "; sidepool posts spilled: %d", sidepool.PostSpilled())
	if probe != nil {
		b.WriteString("; ")
		b.WriteString(probe.String())
	}
	return b.String()
}
