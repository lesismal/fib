//go:build cgo

// Package interop checks fib's BitTorrent packages against other
// implementations. utp_test.go checks bittorrent/utp against libutp, the
// reference uTP of BitTorrent Inc. that libtorrent's predecessors,
// Transmission and anacrolix/torrent (through go-libutp, a cgo wrapper of
// it) use, in both roles, directly and through a UDP relay that drops and
// reorders datagrams.
package interop

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	libutp "github.com/anacrolix/go-libutp"
	"github.com/lesismal/fib"
	fibutp "github.com/lesismal/fib/bittorrent/utp"
)

func startEngine(t *testing.T) *fib.Engine {
	t.Helper()
	cfg := fib.DefaultConfig()
	cfg.LogSettings = false
	e, err := fib.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Run() }()
	t.Cleanup(func() {
		e.Stop()
		<-done
		_ = e.Close()
	})
	return e
}

// relay forwards datagrams between its clients and target, as a NAT,
// and returns its address. With lossy set it drops one datagram in 20
// each way, and holds back one in 7 until the one after it has gone, or
// for 3ms when none follows: at random, from a fixed seed, for a drop at
// a fixed period locks onto a sender's pattern and drops the same
// retransmission again and again.
//
// A datagram that comes after quietGap of silence its way is spared:
// that is a retransmission timeout's lone packet, or the answer to one.
// libutp, as a dialer, finds its losses only by its timeout (see size),
// sends the oldest packet alone on each, and gives the connection up with
// UTP_ETIMEDOUT after four in a row go unacknowledged. With each of those
// packets and its acknowledgement dropped one time in 20, about one
// recovery in 10^4 lost all four, and libutp quit after 40s in a run
// whose 1MB took tens of recoveries (run 46947600083): a loss pattern no
// sender that recovers this way survives, which says nothing of fib. The
// losses during a transfer, which fib's and libutp's fast retransmits,
// SACKs, RACK and probes recover, are dropped as before; fib's own
// simulation tests lose its timeouts' retransmissions too.
func relay(t *testing.T, target string, lossy bool) string {
	t.Helper()
	front, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ta, _ := net.ResolveUDPAddr("udp4", target)
	t.Cleanup(func() { front.Close() })
	// pipe forwards what read reads with write, dropping and holding
	// back as relay says; a datagram is written with the address it came
	// from.
	trace.reset()
	t.Cleanup(func() {
		if t.Failed() {
			for _, line := range trace.dump() {
				t.Log(line)
			}
		}
	})
	pipe := func(dir string, conn *net.UDPConn, read func([]byte) (int, netip.AddrPort, error), write func([]byte, netip.AddrPort)) {
		buf := make([]byte, 65536)
		var held []byte
		var heldFrom netip.AddrPort
		var last time.Time
		rng := rand.New(rand.NewPCG(uint64(conn.LocalAddr().(*net.UDPAddr).Port), 5))
		for {
			if held != nil {
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Millisecond))
			} else {
				_ = conn.SetReadDeadline(time.Time{})
			}
			m, from, err := read(buf)
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				trace.add(dir, "late", held)
				write(held, heldFrom)
				held = nil
				continue
			}
			if err != nil {
				return
			}
			d := buf[:m]
			now := time.Now()
			quiet := !last.IsZero() && now.Sub(last) >= quietGap
			last = now
			switch r := rng.IntN(140); {
			case lossy && quiet && held == nil:
				trace.add(dir, "spare", d)
				write(d, from)
				continue
			case lossy && r < 7:
				trace.add(dir, "drop", d)
				continue
			case lossy && r < 27 && held == nil:
				trace.add(dir, "hold", d)
				held, heldFrom = append([]byte(nil), d...), from
				continue
			}
			trace.add(dir, "pass", d)
			write(d, from)
			if held != nil {
				trace.add(dir, "late", held)
				write(held, heldFrom)
				held = nil
			}
		}
	}
	// Each client address gets a socket of its own toward target, as a NAT
	// maps it, and the replies on it go back to that address only.
	var mu sync.Mutex
	backs := map[netip.AddrPort]*net.UDPConn{}
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, b := range backs {
			b.Close()
		}
	})
	go pipe("to target", front, front.ReadFromUDPAddrPort, func(d []byte, client netip.AddrPort) {
		mu.Lock()
		back := backs[client]
		if back == nil {
			var err error
			if back, err = net.DialUDP("udp4", nil, ta); err != nil {
				mu.Unlock()
				return
			}
			backs[client] = back
			go pipe("from target", back, func(b []byte) (int, netip.AddrPort, error) {
				n, err := back.Read(b)
				return n, netip.AddrPort{}, err
			}, func(d []byte, _ netip.AddrPort) { _, _ = front.WriteToUDPAddrPort(d, client) })
		}
		mu.Unlock()
		_, _ = back.Write(d)
	})
	return front.LocalAddr().String()
}

// quietGap is the silence after which the lossy relay spares a datagram:
// under libutp's least timeout of a second and fib's of half a second,
// far over the gaps of a transfer on the loopback.
const quietGap = 500 * time.Millisecond

// trace keeps the uTP headers of the last datagrams the relay saw, and
// what it did with each, for a stalled test to show where it stopped. It
// copies the header and formats it only when dumped, so that it costs the
// relay next to nothing: a slower relay hides the stall it is there for.
var trace relayTrace

type traceEntry struct {
	at   time.Time
	dir  string
	what string
	n    int
	head [20]byte
}

type relayTrace struct {
	mu      sync.Mutex
	entries []traceEntry
	n       int
}

const traceLines = 400

func (r *relayTrace) reset() {
	r.mu.Lock()
	r.entries, r.n = make([]traceEntry, traceLines), 0
	r.mu.Unlock()
}

func (r *relayTrace) add(dir, what string, d []byte) {
	r.mu.Lock()
	if r.entries != nil {
		e := &r.entries[r.n%traceLines]
		e.at, e.dir, e.what, e.n = time.Now(), dir, what, len(d)
		copy(e.head[:], d)
		r.n++
	}
	r.mu.Unlock()
}

func (r *relayTrace) dump() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for i := max(r.n-traceLines, 0); i < r.n; i++ {
		e := r.entries[i%traceLines]
		out = append(out, fmt.Sprintf("%s %s %-11s %s", e.at.Format("15:04:05.000"), e.what, e.dir, utpHeader(e.head[:min(e.n, 20)], e.n)))
	}
	return out
}

// utpHeader shows a uTP packet's header (BEP 29): its type, connection ID,
// window, sequence and acknowledgement numbers, and its length.
func utpHeader(d []byte, n int) string {
	if len(d) < 20 {
		return fmt.Sprintf("%d bytes", n)
	}
	types := [...]string{"DATA", "FIN", "STATE", "RESET", "SYN"}
	typ := fmt.Sprint(d[0] >> 4)
	if int(d[0]>>4) < len(types) {
		typ = types[d[0]>>4]
	}
	return fmt.Sprintf("%-5s id=%d wnd=%d seq=%d ack=%d ext=%d len=%d", typ,
		uint16(d[2])<<8|uint16(d[3]), uint32(d[12])<<24|uint32(d[13])<<16|uint32(d[14])<<8|uint32(d[15]),
		uint16(d[16])<<8|uint16(d[17]), uint16(d[18])<<8|uint16(d[19]), d[1], n)
}

func payload(seed uint64, n int) []byte {
	r := rand.New(rand.NewPCG(seed, 1))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

// both writes out while it reads len(in) bytes, and checks them.
func both(c net.Conn, out, in []byte) error {
	errc := make(chan error, 1)
	go func() {
		_, err := c.Write(out)
		errc <- err
	}()
	got := make([]byte, len(in))
	if _, err := io.ReadFull(c, got); err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if err := <-errc; err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if sha256.Sum256(got) != sha256.Sum256(in) {
		return fmt.Errorf("the %d bytes read differ", len(in))
	}
	return nil
}

// toEOF reads c to its end and checks what it read.
func toEOF(c net.Conn, want []byte) error {
	got, err := io.ReadAll(c)
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if sha256.Sum256(got) != sha256.Sum256(want) {
		return fmt.Errorf("read %d bytes to EOF, want %d, or they differ", len(got), len(want))
	}
	return nil
}

// session runs on pairs of connections, a dialer's and an acceptor's:
// size bytes each way at once on the first, then on two more one side
// writes size/2 bytes and closes while the other reads to EOF, each way.
type session struct {
	size   int
	dial   func(ctx context.Context) (net.Conn, error)
	accept func() (net.Conn, error)
}

func (s session) run(t *testing.T) {
	// The acceptor's connections that the dialer's first byte arrives on.
	// libutp hands its application a connection on the SYN, before the
	// handshake is through: one whose answer was lost, given up by the
	// dialer for a SYN of another ID, never gets that byte.
	ready := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := s.accept()
			if err != nil {
				return
			}
			go func() {
				_ = c.SetReadDeadline(time.Now().Add(time.Minute))
				if _, err := io.ReadFull(c, make([]byte, 1)); err != nil {
					c.Close()
					return
				}
				_ = c.SetReadDeadline(time.Time{})
				ready <- c
			}()
		}
	}()
	pair := func() (d, a net.Conn) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		d, err := s.dial(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// libutp's acceptor takes data only once the initiator's first
		// arrive: uTP's initiators speak first.
		if _, err := d.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		select {
		case a = <-ready:
		case <-time.After(time.Minute):
			t.Fatal("the acceptor never read the dialer's first byte")
		}
		return d, a
	}

	d, a := pair()
	start := time.Now()
	fromD, fromA := payload(1, s.size), payload(2, s.size)
	var wg sync.WaitGroup
	wg.Add(2)
	failed := endTogether(t, d, a)
	go func() { defer wg.Done(); failed("dialer", both(d, fromD, fromA)) }()
	go func() { defer wg.Done(); failed("acceptor", both(a, fromA, fromD)) }()
	awaitOrReport(t, &wg, transferLimit, d, a)
	t.Logf("%d bytes each way in %v", s.size, time.Since(start))
	for _, c := range []net.Conn{d, a} {
		if fc, ok := c.(*fibutp.Conn); ok {
			t.Logf("fib's end: %+v, RTT %v", fc.Stats(), fc.RTT())
		}
	}
	d.Close()
	a.Close()
	if t.Failed() {
		// The relay's trace, dumped as the test ends, then shows this
		// connection's last packets, not those of the connections after.
		t.FailNow()
	}

	for _, writerIsDialer := range []bool{true, false} {
		d, a := pair()
		w, r := a, d
		if writerIsDialer {
			w, r = d, a
		}
		dl := time.Now().Add(transferLimit)
		_ = w.SetDeadline(dl)
		_ = r.SetDeadline(dl)
		failed := endTogether(t, d, a)
		data := payload(3, s.size/2)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, err := w.Write(data)
			failed("writer", err)
			w.Close()
		}()
		failed(fmt.Sprintf("reader to EOF (dialer writes: %v)", writerIsDialer), toEOF(r, data))
		r.Close()
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Fatal("the writer did not end once the connections were closed")
		}
		if t.Failed() {
			t.FailNow()
		}
	}
}

// transferLimit bounds a transfer through the relay: a lossy one takes up
// to a minute, libutp recovering each of its losses by a timeout of a
// second or more.
const transferLimit = 3 * time.Minute

// endTogether returns what reports an end of a transfer's connection that
// failed: the first failure fails the test, with what fib's end reports,
// and closes both connections, so that the other end stops at once rather
// than waiting for its idle timeout (libutp ends a connection it gives up
// on without a word, and fib's end then waited 3 minutes to hear from it,
// run 46947600083). What the other end reports once closed is only logged.
func endTogether(t *testing.T, conns ...net.Conn) func(who string, err error) {
	var mu sync.Mutex
	first := ""
	return func(who string, err error) {
		if err == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if first != "" {
			t.Logf("%s, after %s failed and both ends were closed: %v", who, first, err)
			return
		}
		first = who
		t.Errorf("%s: %v", who, err)
		for _, c := range conns {
			if fc, ok := c.(*fibutp.Conn); ok {
				t.Logf("fib's end: %+v, RTT %v", fc.Stats(), fc.RTT())
			}
		}
		for _, c := range conns {
			c.Close()
		}
	}
}

// awaitOrReport waits for wg, and fails the test with what fib's end of
// each connection reports once it has waited for limit: a transfer that
// stopped would otherwise hold the test until go test's own timeout, and
// say nothing of where it stopped.
func awaitOrReport(t *testing.T, wg *sync.WaitGroup, limit time.Duration, conns ...net.Conn) {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return
	case <-time.After(limit):
	}
	for _, c := range conns {
		if fc, ok := c.(*fibutp.Conn); ok {
			t.Errorf("stalled for %v; fib's end: %+v, RTT %v", limit, fc.Stats(), fc.RTT())
		}
	}
	// Closing them ends the reads and writes, whose goroutines report to
	// t: they are waited for before the test ends.
	for _, c := range conns {
		c.Close()
	}
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Error("the transfer's goroutines did not end once its connections were closed")
	}
	t.FailNow()
}

// size is what a session sends each way: several MB on a clean path, less
// through the lossy relay, where libutp recovers slowly. libutp starts a
// connection it dials with a random sequence number but leaves
// fast_resend_seq_nr at 1 (utp_connect after utp_create_socket), so for
// half the numbers it never sends a packet again on a selective
// acknowledgement, only on its retransmission timeout of a second or more.
func size(lossy bool) int {
	if lossy {
		return 1 << 20
	}
	return 4 << 20
}

func TestUTPFibDialsLibutp(t *testing.T) {
	for _, lossy := range []bool{false, true} {
		t.Run(fmt.Sprintf("lossy=%v", lossy), func(t *testing.T) {
			e := startEngine(t)
			ls, err := libutp.NewSocket("udp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ls.Close()
			target := relay(t, ls.Addr().String(), lossy)
			session{
				size: size(lossy),
				dial: func(ctx context.Context) (net.Conn, error) {
					return fibutp.DialContext(ctx, e, target, fibutp.Config{})
				},
				accept: ls.Accept,
			}.run(t)
		})
	}
}

func TestUTPLibutpDialsFib(t *testing.T) {
	for _, lossy := range []bool{false, true} {
		t.Run(fmt.Sprintf("lossy=%v", lossy), func(t *testing.T) {
			e := startEngine(t)
			fs, err := fibutp.Listen(e, "udp4", "127.0.0.1:0", fibutp.Config{})
			if err != nil {
				t.Fatal(err)
			}
			defer fs.Close()
			ls, err := libutp.NewSocket("udp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ls.Close()
			target := relay(t, fs.Addr().String(), lossy)
			session{
				size: size(lossy),
				dial: func(ctx context.Context) (net.Conn, error) {
					// libutp gives a dial up once its SYN has gone
					// unanswered twice (utp_check_timeouts: CS_SYN_SENT
					// and retransmit_count >= 2), which the lossy relay
					// brings about now and then; dial again, as its
					// callers would.
					for {
						c, err := ls.DialContext(ctx, "udp4", target)
						if err == nil || err.Error() != "UTP_ETIMEDOUT" || ctx.Err() != nil {
							return c, err
						}
					}
				},
				accept: fs.Accept,
			}.run(t)
		})
	}
}
