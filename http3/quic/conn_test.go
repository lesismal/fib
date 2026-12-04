package quic

import (
	"bytes"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesismal/fib/bufferpool"
	"github.com/lesismal/fib/tlstest"
)

// pipeEnd is one side of an in-memory path. Datagrams are delivered in
// order on a goroutine of their own, as a network would, and some may be
// dropped on purpose.
type pipeEnd struct {
	queue chan []byte
	peer  *pipeEnd
	loss  float64
	// drop, when set, decides the fate of each datagram instead of loss.
	drop func([]byte) bool
	// mtu, when set, drops the datagrams larger than it, as a path does
	// those with the Don't Fragment bit; df says SetDontFragment succeeds,
	// which path MTU discovery waits for.
	mtu    int
	df     bool
	mu     sync.Mutex
	closed bool
}

func (p *pipeEnd) SetDontFragment() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.df {
		return errors.ErrUnsupported
	}
	return nil
}

func (p *pipeEnd) Send(d []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return net.ErrClosed
	}
	if p.mtu > 0 && len(d) > p.mtu {
		return nil
	}
	if p.drop != nil && p.drop(d) || p.drop == nil && p.loss > 0 && mrand.Float64() < p.loss {
		return nil
	}
	select {
	case p.peer.queue <- bytes.Clone(d):
	default:
		// A full queue is a full socket buffer: the datagram is lost.
	}
	return nil
}

func (p *pipeEnd) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	return nil
}

func newPipe() (a, b *pipeEnd) {
	a = &pipeEnd{queue: make(chan []byte, 4096)}
	b = &pipeEnd{queue: make(chan []byte, 4096)}
	a.peer, b.peer = b, a
	return a, b
}

// testHandler records what a connection hears.
type testHandler struct {
	mu        sync.Mutex
	handshake chan struct{}
	closed    chan error
	data      map[uint64][]byte
	fin       map[uint64]bool
	finished  chan uint64
	finSet    map[uint64]bool
	reset     chan uint64
	onData    func(s *Stream, data []byte, fin bool)
}

func newTestHandler() *testHandler {
	return &testHandler{
		handshake: make(chan struct{}),
		closed:    make(chan error, 1),
		data:      make(map[uint64][]byte),
		fin:       make(map[uint64]bool),
		finished:  make(chan uint64, 1024),
		finSet:    make(map[uint64]bool),
		reset:     make(chan uint64, 1024),
	}
}

func (h *testHandler) OnHandshake(*Conn) { close(h.handshake) }
func (h *testHandler) OnStreamData(s *Stream, data []byte, fin bool) {
	h.mu.Lock()
	h.data[s.ID()] = append(h.data[s.ID()], data...)
	h.fin[s.ID()] = fin
	h.mu.Unlock()
	if h.onData != nil {
		h.onData(s, data, fin)
	}
	if fin {
		h.finished <- s.ID()
	}
}
func (h *testHandler) OnStreamReset(s *Stream, code uint64) {
	// Past the buffer, which no test reads that far into, a reset is
	// dropped rather than blocking the connection's goroutine: a test that
	// failed before reading its resets would otherwise hang the pair's
	// close until the package times out.
	select {
	case h.reset <- s.ID():
	default:
	}
}
func (h *testHandler) OnStopSending(*Stream, uint64) {}
func (h *testHandler) OnStreamsAvailable(*Conn)      {}
func (h *testHandler) OnClose(_ *Conn, err error) {
	// A connection closes once, but a handler that a test gave a second
	// one keeps the first close for the test to read: the second never
	// blocks the goroutine that ends the connection.
	select {
	case h.closed <- err:
	default:
	}
}

func (h *testHandler) received(id uint64) []byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.data[id]
}

type testPair struct {
	client, server       *Conn
	clientH, serverH     *testHandler
	clientEnd, serverEnd *pipeEnd
	done                 chan struct{}
	wg                   sync.WaitGroup
	serverMu             sync.Mutex
	// stray gets what reaches the server while it has no connection.
	stray func(d []byte)
	// drained hears that the server has taken drainServer's sentinel, and
	// with it everything the client sent ahead of it.
	drained chan struct{}
	// bursts has the server take what has piled up for it with one
	// HandleDatagrams, as a fib server does, rather than a datagram a call.
	bursts atomic.Bool
	// gather, when set, has the server take that many datagrams with one
	// HandleDatagrams, however far apart a busy runner sends them.
	gather atomic.Int32
}

// close stops the pair's goroutines and ends its connections, whose timers
// would otherwise go on probing and sending until they idle out, a load on
// the tests that run after them.
func (p *testPair) close() {
	close(p.done)
	p.wg.Wait()
	p.serverMu.Lock()
	server := p.server
	p.serverMu.Unlock()
	for _, c := range []*Conn{p.client, server} {
		if c != nil {
			c.Abort(errTestOver)
		}
	}
}

// errTestOver is what a test pair's connections end with once the test is
// over.
var errTestOver = errors.New("test over")

// newTestPair connects a client and a server over a pipe. The server starts
// on the first datagram that reaches it, as a fib server does.
func newTestPair(t testing.TB, loss float64, configure func(client, server *Config)) *testPair {
	t.Helper()
	return newTestPairWith(t, loss, configure, nil)
}

// newTestPairWith is newTestPair for a test that has something to do with the
// client as soon as it is dialed, before the handshake can have got anywhere:
// afterDial runs then.
func newTestPairWith(t testing.TB, loss float64, configure func(client, server *Config), afterDial func(*Conn)) *testPair {
	t.Helper()
	return newTestPairOpts(t, loss, configure, pairOpts{afterDial: afterDial})
}

// pairOpts are the less usual things a test pair can be asked for.
type pairOpts struct {
	// afterDial runs with the client as soon as it is dialed.
	afterDial func(*Conn)
	// wrapServer, if set, gives the server a handler built around the pair's
	// own; wrapClient does the same for the client's.
	wrapServer func(*testHandler) Handler
	wrapClient func(*testHandler) Handler
	// pipes, if set, is told the ends of the path before anything is sent.
	pipes func(client, server *pipeEnd)
	// remote, if set, is the peer address the client dials and the server
	// accepts from, in place of a loopback IPv4 one: a test of a path whose
	// address family changes what it carries sets an IPv6 address.
	remote net.Addr
	// retry, if set, has the server answer an Initial without a token of
	// the key's with a Retry, and check the tokens of the others with it.
	retry *TokenKey
}

func newTestPairOpts(t testing.TB, loss float64, configure func(client, server *Config), opts pairOpts) *testPair {
	t.Helper()
	afterDial := opts.afterDial
	serverTLS, clientTLS, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	serverTLS.NextProtos = []string{"test"}
	clientTLS.NextProtos = []string{"test"}
	cc := Config{TLSConfig: clientTLS}
	sc := Config{TLSConfig: serverTLS}
	if configure != nil {
		configure(&cc, &sc)
	}
	sc.TokenKey = opts.retry
	// On a path that loses datagrams the first flights can be lost several
	// times over before either side has a round-trip time, and each probe
	// timeout until then is twice the last, starting from a second: at one
	// datagram in five, a handshake in a few thousand is still going after
	// the ten seconds it is given by default. That is the path, not the
	// connection, so such a pair is given longer.
	handshakeWait := 10 * time.Second
	if loss > 0 {
		handshakeWait = 60 * time.Second
		for _, c := range []*Config{&cc, &sc} {
			if c.HandshakeTimeout == 0 {
				c.HandshakeTimeout = handshakeWait
			}
		}
	}
	p := &testPair{clientH: newTestHandler(), serverH: newTestHandler(), done: make(chan struct{}), drained: make(chan struct{}, 1)}
	p.clientEnd, p.serverEnd = newPipe()
	p.clientEnd.loss, p.serverEnd.loss = loss, loss
	var serverHandler Handler = p.serverH
	if opts.wrapServer != nil {
		serverHandler = opts.wrapServer(p.serverH)
	}
	var clientHandler Handler = p.clientH
	if opts.wrapClient != nil {
		clientHandler = opts.wrapClient(p.clientH)
	}
	if opts.pipes != nil {
		opts.pipes(p.clientEnd, p.serverEnd)
	}
	var addr net.Addr = &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
	if opts.remote != nil {
		addr = opts.remote
	}
	p.wg.Add(2)
	go func() {
		defer p.wg.Done()
		for {
			select {
			case d := <-p.serverEnd.queue:
				if bytes.Equal(d, drainDatagram) {
					p.drained <- struct{}{}
					continue
				}
				p.serverMu.Lock()
				if p.server == nil {
					if p.stray != nil {
						p.stray(d)
					} else if k := opts.retry; k != nil && IsInitial(d) && k.Check(d, addr) == TokenMissing {
						_ = p.serverEnd.Send(k.Retry(d, addr))
					} else if IsInitial(d) {
						p.server = Accept(p.serverEnd, addr, sc, serverHandler, d)
					}
					p.serverMu.Unlock()
					continue
				}
				s := p.server
				p.serverMu.Unlock()
				if n := int(p.gather.Swap(0)); n > 0 {
					burst := [][]byte{d}
					for len(burst) < n {
						select {
						case d := <-p.serverEnd.queue:
							burst = append(burst, d)
						case <-p.done:
							return
						}
					}
					s.HandleDatagrams(burst)
					continue
				}
				if !p.bursts.Load() {
					s.HandleDatagram(d)
					continue
				}
				// A flight of datagrams is all there once the path has
				// been quiet for a while.
				burst := [][]byte{d}
				for more := true; more; {
					select {
					case d := <-p.serverEnd.queue:
						burst = append(burst, d)
					case <-time.After(2 * time.Millisecond):
						more = false
					}
				}
				s.HandleDatagrams(burst)
			case <-p.done:
				return
			}
		}
	}()
	p.client, err = Dial(p.clientEnd, addr, cc, clientHandler)
	if err != nil {
		t.Fatal(err)
	}
	if afterDial != nil {
		afterDial(p.client)
	}
	go func() {
		defer p.wg.Done()
		for {
			select {
			case d := <-p.clientEnd.queue:
				p.client.HandleDatagram(d)
			case <-p.done:
				return
			}
		}
	}()
	t.Cleanup(p.close)
	select {
	case <-p.clientH.handshake:
	case err := <-p.clientH.closed:
		t.Fatalf("client closed during handshake: %v", err)
	case <-time.After(handshakeWait):
		t.Fatal("handshake timed out")
	}
	// The client's handshake is complete before its Finished is sent, so
	// the server may not have it yet: a close from the client now would
	// reach a server that can still read Handshake packets, and it would
	// get the transport close that stands in for an application close
	// there (RFC 9000 section 10.2.3) rather than the application's own.
	select {
	case <-p.serverH.handshake:
	case err := <-p.serverH.closed:
		t.Fatalf("server closed during handshake: %v", err)
	case <-time.After(handshakeWait):
		t.Fatal("server handshake timed out")
	}
	return p
}

func waitFinished(t testing.TB, h *testHandler, id uint64) {
	t.Helper()
	waitFinishedWithin(t, h, id, 20*time.Second)
}

// lossyStreamWait is how long a stream on a path that loses datagrams is
// given to finish. A handshake that lost a flight takes its first round-trip
// sample from an acknowledgement that came a probe timeout late, which RFC
// 9002 counts as it is: a handshake of a second leaves a smoothed RTT of a
// second and a variance of half that, and the 13s handshake a Windows runner
// once had at 20% loss left a probe timeout of tens of seconds, so a stream
// that then lost a packet more than once went past 20s. Measured on 4000
// lossy pairs, the slowest transfers were exactly those after such a
// handshake; the path is at fault, not the connection.
const lossyStreamWait = 2 * time.Minute

func waitFinishedWithin(t testing.TB, h *testHandler, id uint64, wait time.Duration) {
	t.Helper()
	timeout := time.After(wait)
	for !h.finSet[id] {
		select {
		case got := <-h.finished:
			h.finSet[got] = true
		case err := <-h.closed:
			t.Fatalf("connection closed: %v", err)
		case <-timeout:
			t.Fatalf("stream %d not finished", id)
		}
	}
}

// waitQuiet waits for the end of the handshake to go by: neither end with a
// packet in flight that asks for an acknowledgement, nor an acknowledgement
// still to send. A test that counts what is sent after it counts only what
// it asks for, not the probe a waiting acknowledgement leads to: on a path
// this fast the probe timeout is barely longer than the peer may hold its
// acknowledgement back, and a busy runner makes up the difference.
func waitQuiet(t *testing.T, p *testPair) {
	t.Helper()
	quiet := func(c *Conn) bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for i := range c.spaces {
			s := &c.spaces[i]
			if s.tx != nil && !s.discarded && (s.ackElicitingInFlight > 0 || s.ackPending) {
				return false
			}
		}
		return true
	}
	server := p.serverConn(t)
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if quiet(p.client) && quiet(server) {
			return
		}
	}
	t.Fatal("the handshake's last packets still waiting for acknowledgement")
}

// drainDatagram is a datagram no connection makes: drainServer sends it to
// have the server report that it has taken everything sent before it.
var drainDatagram = []byte("test: the server has taken what came before")

// drainServer waits until the server has taken every datagram the client
// sent before it: the server's goroutine takes them from the pipe in order,
// so its taking the sentinel after them means they have all been handled. A
// test that changes what the server does with what reaches it, as
// TestStatelessReset does when it forgets the connection, has to know that
// the client has nothing of its own still on the way: that would get the new
// answer instead of what the test sends after. The pair must not be
// gathering or bursting datagrams, which take the sentinel with them.
func (p *testPair) drainServer(t *testing.T) {
	t.Helper()
	_ = p.clientEnd.Send(drainDatagram)
	select {
	case <-p.drained:
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not take the drain datagram")
	}
}

func TestHandshakeAndEcho(t *testing.T) {
	p := newTestPair(t, 0, nil)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		_ = s.Write(data, fin)
	}
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("hello, quic"), true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, s.ID())
	if got := p.clientH.received(s.ID()); string(got) != "hello, quic" {
		t.Fatalf("echo %q", got)
	}
	state := p.client.ConnectionState()
	if state.NegotiatedProtocol != "test" || state.Version != tls.VersionTLS13 {
		t.Fatalf("state %+v", state)
	}
}

// A stream that arrives whole in one frame, as most requests do, reaches
// the handler in one call, its data with the end, rather than a call for
// the data and another for the end.
func TestEndArrivesWithTheData(t *testing.T) {
	p := newTestPair(t, 0, nil)
	type call struct {
		data string
		fin  bool
	}
	var mu sync.Mutex
	var calls []call
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		mu.Lock()
		calls = append(calls, call{string(data), fin})
		mu.Unlock()
	}
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("hello, quic"), true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.serverH, s.ID())
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 1 || calls[0] != (call{"hello, quic", true}) {
		t.Fatalf("calls %+v", calls)
	}
}

func testTransfer(t *testing.T, loss float64, size int) { testTransferWith(t, loss, size, nil) }

// testTransferWith is testTransfer with the pair's configs set up by
// configure.
func testTransferWith(t *testing.T, loss float64, size int, configure func(client, server *Config)) {
	p := newTestPair(t, loss, configure)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		_ = s.Write(data, fin)
	}
	payload := make([]byte, size)
	_, _ = rand.Read(payload)
	start := time.Now()
	var streams []*Stream
	for i := 0; i < 4; i++ {
		s, err := p.client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Write(payload, true); err != nil {
			t.Fatal(err)
		}
		streams = append(streams, s)
	}
	wait := 20 * time.Second
	if loss > 0 {
		wait = lossyStreamWait
	}
	for _, s := range streams {
		waitFinishedWithin(t, p.clientH, s.ID(), wait)
		if got := p.clientH.received(s.ID()); !bytes.Equal(got, payload) {
			t.Fatalf("stream %d: got %d bytes, want %d", s.ID(), len(got), len(payload))
		}
	}
	elapsed := time.Since(start)
	total := float64(len(streams)*size) / (1 << 20)
	t.Logf("%.0f%% loss: %.1f MiB each way in %v, %.1f MiB/s", loss*100, total, elapsed.Round(time.Millisecond),
		total/elapsed.Seconds())
}

func TestTransfer(t *testing.T) { testTransfer(t, 0, 2<<20) }

func TestTransferWithLoss(t *testing.T) { testTransfer(t, 0.05, 256<<10) }

func TestTransferWithLossNewReno(t *testing.T) {
	testTransferWith(t, 0.05, 256<<10, func(client, server *Config) {
		client.CongestionControl, server.CongestionControl = NewReno, NewReno
	})
}

// TestLossyTransfer is the measurement of throughput under loss: 20 MiB each
// way, at 5% random loss and without. It is a load test, which runs only on
// the benchmark host, and only when FIB_QUIC_LOSSY is set.
func TestLossyTransfer(t *testing.T) {
	if os.Getenv("FIB_QUIC_LOSSY") == "" {
		t.Skip("a load test: set FIB_QUIC_LOSSY on the benchmark host")
	}
	for _, algo := range []CongestionControl{CUBIC, NewReno} {
		for _, loss := range []float64{0, 0.05} {
			t.Logf("%v:", algo)
			testTransferWith(t, loss, 5<<20, func(client, server *Config) {
				client.CongestionControl, server.CongestionControl = algo, algo
			})
		}
	}
}

func TestHandshakeWithLoss(t *testing.T) {
	for i := 0; i < 5; i++ {
		testTransfer(t, 0.2, 16<<10)
	}
}

func TestManyStreams(t *testing.T) {
	p := newTestPair(t, 0, func(_, server *Config) { server.MaxIncomingStreams = 10 })
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		_ = s.Write(data, fin)
	}
	done := 0
	for done < 100 {
		s, err := p.client.OpenStream()
		if errors.Is(err, ErrStreamLimit) {
			time.Sleep(time.Millisecond)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		_ = s.Write([]byte("x"), true)
		waitFinished(t, p.clientH, s.ID())
		done++
	}
}

func TestStreamReset(t *testing.T) {
	p := newTestPair(t, 0, nil)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Write([]byte("partial"), false)
	s.Reset(7)
	select {
	case id := <-p.serverH.reset:
		if id != s.ID() {
			t.Fatalf("reset of %d", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no reset")
	}
}

func TestApplicationClose(t *testing.T) {
	p := newTestPair(t, 0, nil)
	p.client.Close(0x42, "bye")
	select {
	case err := <-p.serverH.closed:
		var appErr *ApplicationError
		if !errors.As(err, &appErr) || appErr.Code != 0x42 || appErr.Reason != "bye" || !appErr.Remote {
			t.Fatalf("server got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server not closed")
	}
	if err := <-p.clientH.closed; err == nil {
		t.Fatal("client closed without an error")
	}
}

func TestIdleTimeout(t *testing.T) {
	p := newTestPair(t, 0, func(client, _ *Config) { client.MaxIdleTimeout = 200 * time.Millisecond })
	select {
	case err := <-p.serverH.closed:
		if !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("server got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not idle out")
	}
}

func TestKeepAlive(t *testing.T) {
	// The server hears from the client every keep-alive period plus its own
	// ack delay, about 130ms here. A 300ms idle timeout left too little room
	// for a loaded macOS runner under -race, which has held a timer back
	// longer than that, so the timeout is a second, and the wait covers
	// more than two of them.
	//
	// It failed twice on macOS runners and once on Windows with the server
	// idling out, so the test now tells a connection that stopped sending
	// from a process the runner stopped: it keeps when each datagram went
	// each way, and a ticker's longest gap, which a process frozen for most
	// of the idle timeout shows too.
	var mu sync.Mutex
	var sent [2][]time.Duration // client to server, server to client
	start := time.Now()
	record := func(dir int) func([]byte) bool {
		return func([]byte) bool {
			mu.Lock()
			sent[dir] = append(sent[dir], time.Since(start))
			mu.Unlock()
			return false
		}
	}
	p := newTestPairOpts(t, 0, func(client, _ *Config) {
		client.MaxIdleTimeout = time.Second
		client.KeepAlivePeriod = 100 * time.Millisecond
	}, pairOpts{pipes: func(client, server *pipeEnd) {
		client.drop, server.drop = record(0), record(1)
	}})
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var maxTickGap time.Duration
	last := time.Now()
	end := time.After(2500 * time.Millisecond)
	for {
		var err error
		var who string
		select {
		case now := <-tick.C:
			maxTickGap = max(maxTickGap, now.Sub(last))
			last = now
			continue
		case <-end:
			return
		case err = <-p.serverH.closed:
			who = "server"
		case err = <-p.clientH.closed:
			who = "client"
		}
		maxTickGap = max(maxTickGap, time.Since(last))
		mu.Lock()
		gaps := [2]time.Duration{}
		for dir, ts := range sent {
			for i := 1; i < len(ts); i++ {
				gaps[dir] = max(gaps[dir], ts[i]-ts[i-1])
			}
		}
		msg := fmt.Sprintf("%s closed after %v: %v; client sent %d datagrams (longest gap %v, last at %v), server %d (longest gap %v); longest ticker gap %v",
			who, time.Since(start).Round(time.Millisecond), err,
			len(sent[0]), gaps[0], sent[0][len(sent[0])-1], len(sent[1]), gaps[1], maxTickGap)
		mu.Unlock()
		if maxTickGap > 700*time.Millisecond {
			// The process itself did not run for most of the idle timeout:
			// no timer could have kept the connection alive.
			t.Skip("the runner stalled the process: " + msg)
		}
		t.Fatal(msg)
	}
}

func TestStatelessReset(t *testing.T) {
	key := NewResetKey()
	p := newTestPair(t, 0, func(_, server *Config) { server.ResetKey = &key })
	// The end of the handshake leaves datagrams on their way, an
	// acknowledgement of the server's last packet among them. The forgotten
	// server would answer one of those with the reset too, and the client,
	// closed by it before the stream below, could not open one: let both
	// ends go quiet, and the server take all the client sent, so that what
	// the test sends is the next datagram it answers.
	waitQuiet(t, p)
	p.drainServer(t)
	// The server forgets the connection; what the client sends next is
	// answered with a stateless reset.
	p.serverMu.Lock()
	p.server.Abort(errors.New("forgotten"))
	p.server = nil
	p.stray = func(d []byte) {
		if reset := key.StatelessReset(d); reset != nil {
			_ = p.serverEnd.Send(reset)
		}
	}
	p.serverMu.Unlock()
	// The server closes its end of the pipe as it closes, which may be on a
	// goroutine of its own, one that was dispatching when Abort came: only
	// once it has can the end be opened again for the reset.
	select {
	case <-p.serverH.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("server not closed")
	}
	p.serverEnd.mu.Lock()
	p.serverEnd.closed = false
	p.serverEnd.mu.Unlock()
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Write([]byte("anyone there?"), true)
	select {
	case err := <-p.clientH.closed:
		if !errors.Is(err, ErrStatelessReset) {
			t.Fatalf("client got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("client not reset")
	}
}

func TestVersionNegotiationPacket(t *testing.T) {
	d := make([]byte, 1200)
	d[0] = 0xc0
	copy(d[1:5], []byte{0x0a, 0x0a, 0x0a, 0x0a})
	d[5] = 8
	copy(d[6:14], "dcid----")
	d[14] = 4
	copy(d[15:19], "scid")
	vn := VersionNegotiation(d)
	if vn == nil {
		t.Fatal("no version negotiation")
	}
	h, err := parseHeader(vn, 0)
	if err != errUnknownVersion || h.version != 0 || string(h.dcid) != "scid" || string(h.scid) != "dcid----" {
		t.Fatalf("header %+v %v", h, err)
	}
	if IsInitial(d) {
		t.Fatal("unknown version taken for an Initial")
	}
}

func TestPathResponsesBounded(t *testing.T) {
	c := &Conn{}
	for i := 0; i < 100; i++ {
		c.queuePathResponse([8]byte{byte(i)})
	}
	if len(c.pathResponses) != maxPathResponses {
		t.Fatalf("%d responses queued, want %d", len(c.pathResponses), maxPathResponses)
	}
	for i, r := range c.pathResponses {
		if want := byte(100 - maxPathResponses + i); r[0] != want {
			t.Fatalf("response %d answers challenge %d, want %d", i, r[0], want)
		}
	}
}

// TestPathChallengeFlood sends many PATH_CHALLENGE frames in one packet: the
// connection answers without queueing them all, and stays up.
func TestPathChallengeFlood(t *testing.T) {
	p := newTestPair(t, 0, nil)
	var payload []byte
	for i := 0; i < 100; i++ {
		payload = append(payload, framePathChallenge, byte(i), 1, 2, 3, 4, 5, 6, 7)
	}
	c := p.client
	c.mu.Lock()
	pn := c.spaces[spaceApp].nextPN
	c.spaces[spaceApp].nextPN++
	d := sealPayload(c, spaceApp, 4, pn, payload)
	c.mu.Unlock()
	_ = p.clientEnd.Send(d)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) { _ = s.Write(data, fin) }
	s, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Write([]byte("still there"), true)
	waitFinished(t, p.clientH, s.ID())
	p.server.mu.Lock()
	queued := len(p.server.pathResponses)
	p.server.mu.Unlock()
	if queued > maxPathResponses {
		t.Fatalf("%d responses queued", queued)
	}
}

// TestKeyUpdate lowers the AEAD confidentiality limit so that a short
// exchange passes it: the side that reaches it updates its keys, the peer
// follows, and the data keeps flowing.
func TestKeyUpdate(t *testing.T) {
	testAEADLimits.confidentiality.Store(4)
	t.Cleanup(func() { testAEADLimits.confidentiality.Store(0) })
	p := newTestPair(t, 0, nil)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) { _ = s.Write(data, fin) }
	for i := 0; i < 20; i++ {
		s, err := p.client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Write([]byte("round"), true); err != nil {
			t.Fatal(err)
		}
		waitFinished(t, p.clientH, s.ID())
		if got := p.clientH.received(s.ID()); string(got) != "round" {
			t.Fatalf("echo %q", got)
		}
	}
	// Both directions have updated their keys several times. One side may
	// be a phase ahead, having just started an update the other has not
	// answered yet, but no further than that.
	for _, c := range []*Conn{p.client, p.server} {
		c.mu.Lock()
		txGen, rxGen := c.txGen, c.rxGen
		c.mu.Unlock()
		if txGen == 0 || rxGen == 0 || txGen > rxGen+1 || rxGen > txGen+1 {
			t.Fatalf("client=%v: tx generation %d, rx generation %d", c.isClient, txGen, rxGen)
		}
	}
}

// TestIntegrityLimit ends a connection whose keys have been attacked with
// more forgeries than the AEAD allows (RFC 9001 section 6.6).
func TestIntegrityLimit(t *testing.T) {
	testAEADLimits.integrity.Store(3)
	t.Cleanup(func() { testAEADLimits.integrity.Store(0) })
	p := newTestPair(t, 0, nil)
	// Short header packets for the client's connection ID that no key opens.
	forged := make([]byte, 64)
	p.client.mu.Lock()
	copy(forged[1:], p.client.scid)
	p.client.mu.Unlock()
	forged[0] = 0x40
	for i := 0; i < 5; i++ {
		forged[len(forged)-1] = byte(i)
		_ = p.serverEnd.Send(forged)
	}
	select {
	case err := <-p.clientH.closed:
		var te *TransportError
		if !errors.As(err, &te) || te.Code != errAEADLimitReached {
			t.Fatalf("closed with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("connection survived the forgeries")
	}
}

// watchSends records the size of every datagram end sends from now on.
func watchSends(end *pipeEnd) func() []int {
	var mu sync.Mutex
	var sizes []int
	end.mu.Lock()
	end.drop = func(d []byte) bool {
		mu.Lock()
		sizes = append(sizes, len(d))
		mu.Unlock()
		return false
	}
	end.mu.Unlock()
	return func() []int {
		mu.Lock()
		defer mu.Unlock()
		return append([]int(nil), sizes...)
	}
}

func TestMaxDatagramSize(t *testing.T) {
	p := newTestPair(t, 0, func(_, server *Config) { server.MaxDatagramSize = 1350 })
	payload := make([]byte, 64<<10)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if fin {
			_ = s.Write(payload, true)
		}
	}
	serverSizes := watchSends(p.serverEnd)
	clientSizes := watchSends(p.clientEnd)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(payload, true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, s.ID())
	largest := func(sizes []int) int { return slices.Max(append(sizes, 0)) }
	if got := largest(serverSizes()); got != 1350 {
		t.Errorf("server's largest datagram is %d bytes, want 1350", got)
	}
	if got := largest(clientSizes()); got != maxDatagram {
		t.Errorf("client's largest datagram is %d bytes, want the default %d", got, maxDatagram)
	}
}

// TestWriteDuringSlowHandlerCall writes from another goroutine while a
// handler call blocks: the write is sent without waiting for the call to
// return, as are acknowledgements and loss recovery.
func TestWriteDuringSlowHandlerCall(t *testing.T) {
	p := newTestPair(t, 0, nil)
	release := make(chan struct{})
	defer close(release)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if !fin {
			return
		}
		go func() {
			// Once the acknowledgement of the request is out, so that the
			// write is all there is to send.
			time.Sleep(100 * time.Millisecond)
			_ = s.Write([]byte("early"), true)
		}()
		<-release
	}
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("request"), true); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-p.clientH.finished:
		if id != s.ID() || string(p.clientH.received(id)) != "early" {
			t.Fatalf("stream %d finished with %q", id, p.clientH.received(id))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the write waited for the handler call to return")
	}
}

// TestWritesDuringHandlerCallShareDatagrams writes many small pieces while
// the handler is told of a request: they leave together, not a datagram each.
func TestWritesDuringHandlerCallShareDatagrams(t *testing.T) {
	p := newTestPair(t, 0, nil)
	const pieces = 20
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if !fin {
			return
		}
		for i := 0; i < pieces; i++ {
			_ = s.Write([]byte("0123456789012345678901234567890123456789"), i == pieces-1)
		}
	}
	// A first request lets the end of the handshake go by, so that only the
	// answer to the second one is counted.
	first, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Write([]byte("request"), true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, first.ID())
	waitQuiet(t, p)
	serverSizes := watchSends(p.serverEnd)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("request"), true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, s.ID())
	if got := len(p.clientH.received(s.ID())); got != pieces*40 {
		t.Fatalf("received %d bytes, want %d", got, pieces*40)
	}
	if n := len(serverSizes()); n > 2 {
		t.Fatalf("%d writes left in %d datagrams, want them together: %v", pieces, n, serverSizes())
	}
}

// Once the peer has acknowledged an ACK frame, the ranges it covered are no
// longer sent, so a connection whose peer's packet numbers have gaps, lost
// or skipped, keeps sending acknowledgements of a few ranges rather than of
// every range ever kept (RFC 9000 section 13.2.4).
func TestAckRangesForgotten(t *testing.T) {
	p := newTestPair(t, 0, nil)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) { _ = s.Write(data, fin) }
	// The client's packets go missing now and then, which leaves gaps in
	// what the server has received.
	p.clientEnd.mu.Lock()
	p.clientEnd.loss = 0.1
	p.clientEnd.mu.Unlock()
	payload := make([]byte, 256<<10)
	_, _ = rand.Read(payload)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(payload, true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, s.ID())
	p.server.mu.Lock()
	ranges := len(p.server.spaces[spaceApp].recv)
	p.server.mu.Unlock()
	if ranges >= maxAckRanges/2 {
		t.Fatalf("the server still acknowledges %d ranges", ranges)
	}
}

// A request whose answer comes from another goroutine, with the connection
// told to expect it, is acknowledged in the answer rather than in a packet of
// its own ahead of it, even when the request took packets enough to want an
// acknowledgement at once; one whose answer is late is acknowledged anyway.
func TestExpectedWriteCarriesTheAck(t *testing.T) {
	t.Run("prompt", func(t *testing.T) {
		// An answer whose goroutine a busy runner keeps from running for
		// longer than flushHold finds the acknowledgement gone ahead of it,
		// as it should: only an answer written while the connection was
		// still waiting for it that leaves without it fails.
		//
		// A runner can also pause the connection's own goroutine between
		// the answer's write and its flush, past flushHold, as a macOS one
		// did once ("the server sent [536 31]"): so an answer that went
		// without the acknowledgement fails the test only when every one of
		// three that were waited for did.
		var last []int
		waitedFor := 0
		for range 3 {
			sent, waited := expectedAnswer(t, false)
			if !waited {
				continue
			}
			waitedFor++
			if small(sent) == 0 {
				return
			}
			last = sent
		}
		if waitedFor == 0 {
			t.Fatal("three answers in a row were written after the connection stopped waiting for them")
		}
		t.Fatalf("every answer waited for went without the acknowledgement; the last sent %v", last)
	})
	t.Run("late", func(t *testing.T) {
		// The answer is written once the acknowledgement has gone without
		// it, which it does once flushHold is over.
		if sent, _ := expectedAnswer(t, true); len(sent) < 2 || sent[0] >= 100 {
			t.Fatalf("the server sent %v", sent)
		}
	})
}

// small counts the datagrams too small to carry anything but an
// acknowledgement.
func small(sent []int) int {
	n := 0
	for _, size := range sent {
		if size < 100 {
			n++
		}
	}
	return n
}

// expectedAnswer has the client send a request of three packets, which
// wants an acknowledgement at once, and the server answer it on a goroutine
// of its own, with the connection told to expect the answer; late has the
// answer wait until the server has sent something without it. It returns
// the sizes of the datagrams the server sent after the request, and whether
// the connection was still waiting for the answer once it was written.
func expectedAnswer(t *testing.T, late bool) (sent []int, waited bool) {
	p := newTestPair(t, 0, nil)
	waitQuiet(t, p)
	sends := watchSends(p.serverEnd)
	waitedc := make(chan bool, 1)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if !fin {
			return
		}
		c := s.Conn()
		c.ExpectWrite()
		go func() {
			for deadline := time.Now().Add(5 * time.Second); late && len(sends()) == 0 && time.Now().Before(deadline); {
				time.Sleep(time.Millisecond)
			}
			_ = s.Write(bytes.Repeat([]byte("a"), 500), true)
			waitedc <- stillAwaited(c)
			c.WriteDone()
		}()
	}
	p.gather.Store(3)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(make([]byte, 3000), true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, s.ID())
	return sends(), <-waitedc
}

// stillAwaited reports whether c is still waiting for the writes it was told
// to expect, rather than having stopped once flushHold was over: what it held
// back for them has not been sent without them.
func stillAwaited(c *Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.awaited > 0
}

// The acknowledgement of an upload's data, a stream still arriving, is not
// held for the answers the connection waits for as long as the peer lets an
// acknowledgement wait: the upload has no answer of its own to go with it,
// and its sender waits on the acknowledgement and the credit with it. It
// waits flushHold at most, as one held back for an answer does.
func TestUploadAckNotHeldForAnswers(t *testing.T) {
	// A busy runner can delay the acknowledgement past the bound now and
	// then; held for the max_ack_delay, it never comes that soon.
	bound := (DefaultMaxAckDelay + flushHold) / 2
	var delays []time.Duration
	for range 3 {
		d := uploadAckDelay(t)
		if d < bound {
			return
		}
		delays = append(delays, d)
	}
	t.Fatalf("the upload's data was acknowledged after %v, never within %v", delays, bound)
}

// uploadAckDelay has the server wait for the answer to one request, which
// never comes, while the client uploads on another stream, and returns how
// long after the server took the upload's first burst it sent anything.
func uploadAckDelay(t *testing.T) time.Duration {
	p := newTestPair(t, 0, nil)
	waitQuiet(t, p)
	took := make(chan time.Time, 1)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if fin {
			s.Conn().ExpectWrite()
			return
		}
		select {
		case took <- time.Now():
		default:
		}
	}
	req, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := req.Write([]byte("request"), true); err != nil {
		t.Fatal(err)
	}
	server := p.serverConn(t)
	for deadline := time.Now().Add(5 * time.Second); !stillAwaited(server); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the request never arrived")
		}
	}
	// The request's own acknowledgement goes once it is due.
	waitQuiet(t, p)
	var mu sync.Mutex
	var sent []time.Time
	p.serverEnd.mu.Lock()
	p.serverEnd.drop = func([]byte) bool {
		mu.Lock()
		sent = append(sent, time.Now())
		mu.Unlock()
		return false
	}
	p.serverEnd.mu.Unlock()
	// Three packets of the upload, in one burst, call for an
	// acknowledgement at once.
	p.gather.Store(3)
	upload, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := upload.Write(make([]byte, 3000), false); err != nil {
		t.Fatal(err)
	}
	var at time.Time
	select {
	case at = <-took:
	case <-time.After(5 * time.Second):
		t.Fatal("the upload never arrived")
	}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Microsecond) {
		mu.Lock()
		n := len(sent)
		var first time.Time
		if n > 0 {
			first = sent[0]
		}
		mu.Unlock()
		if n > 0 {
			return max(first.Sub(at), 0)
		}
	}
	t.Fatal("the server never acknowledged the upload")
	return 0
}

// A timer that fires with nothing of its own due, as one set for the probe
// timeout of packets the request has just acknowledged does when its
// goroutine runs late, leaves what waits for an expected write waiting: the
// acknowledgement of the request still leaves with the answer. That holds
// for one that fires while the handler is still being called, before the
// answer is expected, too: it does not start the clock on the wait, which
// would let the acknowledgement go alone flushHold later, should the handler
// take that long, as it once did on a busy macOS runner ("the server sent
// [32 530]").
func TestMootTimerKeepsTheHold(t *testing.T) {
	// As in TestExpectedWriteCarriesTheAck, only an answer written while
	// the connection was still waiting for it counts.
	for range 3 {
		if mootTimerHold(t) {
			return
		}
	}
	t.Fatal("three answers in a row were written after the connection stopped waiting for them")
}

// mootTimerHold runs TestMootTimerKeepsTheHold once and reports whether the
// answer was written while the connection was still waiting for it.
func mootTimerHold(t *testing.T) bool {
	// The acknowledgement of the request waits for the handler at most as
	// long as the server lets an acknowledgement wait, its max_ack_delay,
	// counted from the request's first packet, and then leaves on its own,
	// as it should: at the default 25ms, a busy runner that keeps the
	// handler from the request that long would have it leave before the
	// answer is even expected. Given a second, only a timer that sends what
	// is not due, or starts the wait's clock early, sends it alone.
	//
	// The client holds its acknowledgement of the push as long, so that it
	// goes with the request, and the push's probe timeout, which counts the
	// client's max_ack_delay in, does not come in the meantime. At 25ms it
	// can: on a Windows runner, whose clock moves on every 15.6ms, the
	// client's timer for that acknowledgement fires a tick late, the push is
	// probed first, and a probe the request did not acknowledge comes due
	// again while the handler takes its time, as it most likely did there
	// ("the server sent [34 535]", the acknowledgement gone before the
	// answer was expected). A probe timeout is loss recovery, which rightly
	// does not wait for the handler, and the acknowledgement goes with what
	// it sends.
	p := newTestPair(t, 0, func(client, server *Config) {
		client.MaxAckDelay = time.Second
		server.MaxAckDelay = time.Second
	})
	waitQuiet(t, p)
	server := p.serverConn(t)
	// Something of the server's in flight, which the client acknowledges
	// with its request, since it holds the acknowledgement back for a while.
	push, err := server.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Write(make([]byte, 200), true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, push.ID())
	sends := watchSends(p.serverEnd)
	var before int
	// ackLeft is how long the request's acknowledgement could still wait
	// once the answer was expected; 0 if it had gone already.
	var ackLeft time.Duration
	// inFlight says the server still had something ack-eliciting in flight
	// once the request was there, which a probe timeout may send for.
	var inFlight bool
	moot := make(chan string, 1)
	waitedc := make(chan bool, 1)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if !fin || s == push {
			return
		}
		// Should the client's acknowledgement have gone ahead of its
		// request after all, the request's first packets were acknowledged
		// before it was all there: what counts is what follows.
		before = len(sends())
		c := s.Conn()
		c.mu.Lock()
		inFlight = c.ackElicitingInFlight()
		if !inFlight && !c.lossDeadline.IsZero() {
			moot <- fmt.Sprintf("the probe timeout is still set %v from now for packets acknowledged", c.lossDeadline.Sub(c.now()))
		}
		c.mu.Unlock()
		// The timer fires now, for whatever it was set for, while the
		// handler is still being called, and the handler takes longer than
		// flushHold to expect the answer.
		c.onTimer()
		time.Sleep(3 * flushHold)
		c.ExpectWrite()
		c.mu.Lock()
		if a := &c.spaces[spaceApp]; a.ackPending {
			ackLeft = a.ackDeadline.Sub(c.now())
		}
		c.mu.Unlock()
		// It fires again with the answer expected.
		c.onTimer()
		go func() {
			_ = s.Write(bytes.Repeat([]byte("a"), 500), true)
			waitedc <- stillAwaited(c)
			c.WriteDone()
		}()
	}
	p.gather.Store(3)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	// Three packets of request, which want an acknowledgement at once.
	if err := s.Write(make([]byte, 3000), true); err != nil {
		t.Fatal(err)
	}
	waitFinished(t, p.clientH, s.ID())
	select {
	case m := <-moot:
		t.Fatal(m)
	default:
	}
	if !<-waitedc {
		return false
	}
	// Only an acknowledgement on its own, or with a PING, is this small.
	if sent := sends(); small(sent[before:]) > 0 {
		t.Fatalf("the server sent %v; once the answer was expected, the request's acknowledgement could wait %v more; something of the server's in flight at the request: %v", sent[before:], ackLeft, inFlight)
	}
	return true
}

// Answers to a burst of requests written on goroutines of their own, with
// the connection told to expect them, leave packed together rather than in a
// packet each.
func TestExpectedWritesArePacked(t *testing.T) {
	// An answer whose goroutine a busy runner keeps from running for longer
	// than flushHold leaves on its own, as it should: only a burst that never
	// packs fails.
	var sent []int
	for range 3 {
		var packed bool
		if sent, packed = expectedWritesBurst(t); packed {
			return
		}
	}
	t.Fatalf("%d answers of 600 bytes left in %v", expectedBurst, sent)
}

const expectedBurst = 4

// expectedWritesBurst answers a burst of requests on goroutines of their own
// and returns the sizes of the datagrams the server sent, and whether the
// answers were packed into at most half as many.
func expectedWritesBurst(t *testing.T) ([]int, bool) {
	p := newTestPair(t, 0, func(_, server *Config) { server.MaxDatagramSize = 1350 })
	waitQuiet(t, p)
	p.bursts.Store(true)
	const requests = expectedBurst
	var mu sync.Mutex
	var streams []*Stream
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if !fin {
			return
		}
		s.Conn().ExpectWrite()
		mu.Lock()
		streams = append(streams, s)
		ready := len(streams) == requests
		mu.Unlock()
		if !ready {
			return
		}
		// Every request of the burst has arrived: each is answered on a
		// goroutine of its own.
		for _, s := range streams {
			go func() {
				_ = s.Write(bytes.Repeat([]byte("a"), 600), true)
				s.Conn().WriteDone()
			}()
		}
	}
	sends := watchSends(p.serverEnd)
	var ids []uint64
	for i := 0; i < requests; i++ {
		s, err := p.client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Write([]byte("request"), true); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, s.ID())
	}
	for _, id := range ids {
		waitFinished(t, p.clientH, id)
	}
	// Only the datagrams carrying answers count: acknowledgements of requests
	// that arrive spread out, as on Windows whose timers are coarser than
	// flushHold, may leave on their own before the burst is complete.
	sent := sends()
	answers := 0
	for _, n := range sent {
		if n >= 100 {
			answers++
		}
	}
	return sent, answers <= requests/2
}

// A write expected but not made, as by a handler that keeps its request,
// holds the connection's other writes back once, for flushHold, and not after.
func TestExpectedWriteThatDoesNotCome(t *testing.T) {
	p := newTestPair(t, 0, nil)
	waitQuiet(t, p)
	sends := watchSends(p.clientEnd)
	p.client.ExpectWrite()
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := s.Write([]byte("x"), true); err != nil {
		t.Fatal(err)
	}
	for len(sends()) == 0 {
		if time.Since(start) > time.Second {
			t.Fatal("the write never left")
		}
		time.Sleep(100 * time.Microsecond)
	}
	if waited := time.Since(start); waited < flushHold/2 {
		t.Fatalf("the write left after %v, without waiting for the one expected", waited)
	}
	p.client.mu.Lock()
	awaited := p.client.awaited
	p.client.mu.Unlock()
	if awaited != 0 {
		t.Fatalf("%d writes still expected once they have held the rest back", awaited)
	}
	// Its WriteDone, when it comes at last, is harmless.
	p.client.WriteDone()
}

// serverConn waits for the server's side of the pair to be there.
func (p *testPair) serverConn(t *testing.T) *Conn {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		p.serverMu.Lock()
		s := p.server
		p.serverMu.Unlock()
		if s != nil {
			return s
		}
	}
	t.Fatal("no server connection")
	return nil
}

// A server lets its TLS connection go once the handshake is over, keeping
// the state it reports, and a client that sends it handshake data after that
// is told it was not expected.
func TestServerLetsTLSGo(t *testing.T) {
	p := newTestPair(t, 0, nil)
	time.Sleep(50 * time.Millisecond) // the handshake's last packets
	server := p.serverConn(t)
	server.mu.Lock()
	released := server.tls == nil
	server.mu.Unlock()
	if !released {
		t.Fatal("the server kept its TLS connection past the handshake")
	}
	if state := server.ConnectionState(); !state.HandshakeComplete || state.NegotiatedProtocol != "test" {
		t.Fatalf("the server reports %+v", state)
	}
	p.client.mu.Lock()
	p.client.spaces[spaceApp].cryptoSend.write([]byte{0x04, 0, 0, 0})
	p.client.wantFlush = true
	p.client.mu.Unlock()
	p.client.flush()
	select {
	case err := <-p.serverH.closed:
		var te *TransportError
		if !errors.As(err, &te) || te.Code != errCryptoBase+alertUnexpectedMessage {
			t.Fatalf("the server closed with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server took handshake data after the handshake")
	}
}

// A stream's final write ends the handler's calls for it and drops its
// Context, though the stream lives on until its data is acknowledged.
func TestWriteFinalReleasesStream(t *testing.T) {
	p := newTestPair(t, 0, nil)
	calls := make(chan *Stream, 16)
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		calls <- s
		if s.Context == nil {
			s.Context = "request"
			_ = s.WriteFinal(bufferpool.Append(nil, []byte("answer")), false)
		}
	}
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("first"), false); err != nil {
		t.Fatal(err)
	}
	server := <-calls
	waitFinished(t, p.clientH, s.ID())
	if got := string(p.clientH.received(s.ID())); got != "answer" {
		t.Fatalf("the client read %q", got)
	}
	// What arrives after the final write reaches no handler.
	if err := s.Write([]byte("second"), true); err != nil {
		t.Fatal(err)
	}
	select {
	case <-calls:
		t.Fatal("the handler was called for a stream it was done with")
	case <-time.After(100 * time.Millisecond):
	}
	server.conn.mu.Lock()
	context, released := server.Context, server.released
	server.conn.mu.Unlock()
	if context != nil || !released {
		t.Fatalf("the stream kept its Context %v", context)
	}
}

// A connection that expects a write holds back what it has to send, but with
// nothing to send other than an acknowledgement that is not yet due it holds
// nothing: it sets no hold for the timer to end, and leaves the
// acknowledgement to its own deadline.
func TestHoldWaitsForSomethingToSend(t *testing.T) {
	p := newTestPair(t, 0, nil)
	time.Sleep(50 * time.Millisecond)
	type held struct {
		deadline, ackDeadline, timerAt time.Time
		ackNow, ackPending             bool
	}
	seen := make(chan held, 1)
	release := make(chan struct{})
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if !fin {
			return
		}
		c := s.Conn()
		c.ExpectWrite()
		go func() {
			// Once the handler call is over and the connection has
			// flushed, it waits for this write.
			time.Sleep(10 * time.Millisecond)
			c.mu.Lock()
			app := &c.spaces[spaceApp]
			seen <- held{c.flushDeadline, app.ackDeadline, c.timerAt, app.ackNow, app.ackPending}
			c.mu.Unlock()
			<-release
			_ = s.WriteFinal(bufferpool.Append(nil, []byte("answer")), true)
		}()
	}
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write([]byte("request"), true); err != nil {
		t.Fatal(err)
	}
	h := <-seen
	close(release)
	waitFinished(t, p.clientH, s.ID())
	if h.ackNow {
		t.Skip("the request wanted an acknowledgement at once")
	}
	if !h.ackPending {
		// The sleep above, and the wait for a P behind it, outlasted the
		// acknowledgement delay, as on a loaded Windows runner whose timers
		// tick every 15.6ms: the acknowledgement went out on its timer before
		// the connection was looked at, and there is no timer left to check.
		t.Skip("the acknowledgement went out before the connection was looked at")
	}
	if !h.deadline.IsZero() {
		t.Fatal("a hold was set with nothing to hold back")
	}
	if h.ackDeadline.IsZero() || h.timerAt.IsZero() || h.timerAt.After(h.ackDeadline) {
		t.Fatalf("the timer is set for %v, after the acknowledgement's deadline %v", h.timerAt, h.ackDeadline)
	}
}

// batchSink is a BatchSender that keeps nothing.
type batchSink struct{ batches int }

func (b *batchSink) Send([]byte) error          { return nil }
func (b *batchSink) SendBatch(d [][]byte) error { b.batches++; return nil }
func (b *batchSink) Close() error               { return nil }

// A round of several datagrams is handed to a BatchSender without
// allocating the list of them.
func TestSendDatagramsAllocs(t *testing.T) {
	sink := &batchSink{}
	buf := make([]byte, 3000)
	lens := []uint16{1000, 1000, 1000}
	if allocs := testing.AllocsPerRun(100, func() { sendDatagrams(sink, buf, lens) }); allocs != 0 {
		t.Fatalf("a batched round allocated %v times", allocs)
	}
	if sink.batches == 0 {
		t.Fatal("the round was not sent as a batch")
	}
}
