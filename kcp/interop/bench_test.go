package interop

import (
	"crypto/rand"
	"encoding/binary"
	"hash/crc32"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/lesismal/fib"
	fibkcp "github.com/lesismal/fib/kcp"
	kcpgo "github.com/xtaci/kcp-go/v5"
)

// The benchmarks of a KCP session of fib's against one of
// github.com/xtaci/kcp-go's, over loopback, for a comparison of the two:
// the same messages, the same fast3 tuning, the same windows, with and
// without the crypt and the 10/3 forward error correction, in every
// combination of the libraries' roles. One KiB messages are one KCP
// segment and so one datagram each, for the cost of a packet; 32 KiB
// writes fill the windows, for throughput.
//
// They are run for a benchmark task, never by CI:
//
//	cd kcp/interop && go test -run '^$' -bench . -benchmem -benchtime 2s -timeout 20m
//
// FIB_BENCH_BATCH sets kcp.Config.SendBatch on both ends, for the A/B of
// that knob: the number of datagrams a fib session hands the socket at once,
// and so the longest GSO run it sends.

// benchMsg is a write of one KCP segment and so one datagram: it is the
// packet of the crypt, FEC and allocation numbers.
const benchMsg = 1024

// benchBulk is a write of a window-filling message, for throughput.
const benchBulk = 32 << 10

// benchPair is one arrangement of the two libraries: whose session is the
// client's and whose the server's.
type benchPair struct {
	name      string
	fibClient bool
	fibServer bool
}

var benchPairs = []benchPair{
	{"fib-fib", true, true},
	{"fib-kcpgo", true, false},
	{"kcpgo-fib", false, true},
	{"kcpgo-kcpgo", false, false},
}

// benchCrypt is one framing: the crypt each library is given and the FEC
// shards of both.
type benchCrypt struct {
	name         string
	fib          func() (*fibkcp.Crypt, error)
	kp           func() (kcpgo.BlockCrypt, error)
	data, parity int
}

func benchCrypts() []benchCrypt {
	named := func(name string, n int, g func([]byte) (kcpgo.BlockCrypt, error)) benchCrypt {
		return benchCrypt{name,
			func() (*fibkcp.Crypt, error) { return fibkcp.NewCrypt(name, key) },
			func() (kcpgo.BlockCrypt, error) { return g(key[:n]) },
			0, 0}
	}
	fec := named("aes", 32, kcpgo.NewAESBlockCrypt)
	fec.name, fec.data, fec.parity = "aes-fec10.3", 10, 3
	return []benchCrypt{
		{"plain", func() (*fibkcp.Crypt, error) { return nil, nil }, func() (kcpgo.BlockCrypt, error) { return nil, nil }, 0, 0},
		named("none", 32, kcpgo.NewNoneBlockCrypt),
		named("aes", 32, kcpgo.NewAESBlockCrypt),
		fec,
	}
}

// benchEngine starts fib's engine for one benchmark run and returns it with
// the function that stops and closes it again, so that a run leaves no
// worker behind.
func benchEngine(b *testing.B) (*fib.Engine, func()) {
	b.Helper()
	cfg := fib.DefaultConfig()
	cfg.LogSettings = false
	e, err := fib.New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Run() }()
	return e, func() {
		e.Stop()
		<-done
		_ = e.Close()
	}
}

// tuneKcpGo sets a kcp-go session as fib's Config does: kcptun's fast3,
// both windows at fib's default.
func tuneKcpGo(c *kcpgo.UDPSession) {
	c.SetNoDelay(1, 10, 2, 1)
	c.SetWindowSize(fibkcp.DefaultSendWindow, fibkcp.DefaultRecvWindow)
}

// BenchmarkSession is a session writing 1 KiB messages over loopback as
// fast as its window lets them be acknowledged: one direction, with a
// reader keeping the window open. MB/s is payload by the time of the
// writes; allocs/op is those of one message, both ends counted, and since
// a message is one segment it is also the cost of one datagram.
func BenchmarkSession(b *testing.B) {
	for _, pair := range benchPairs {
		for _, bc := range benchCrypts() {
			b.Run(pair.name+"/"+bc.name, func(b *testing.B) {
				benchSession(b, pair, bc, benchMsg)
			})
		}
	}
}

// BenchmarkBulk is the same session writing 32 KiB messages, twenty-four
// segments queued at once and filled into the windows: MB/s is what the
// framing leaves of the link, and allocs/op is one write's, on both ends.
func BenchmarkBulk(b *testing.B) {
	for _, pair := range benchPairs {
		for _, bc := range benchCrypts() {
			b.Run(pair.name+"/"+bc.name, func(b *testing.B) {
				benchSession(b, pair, bc, benchBulk)
			})
		}
	}
}

func benchSession(b *testing.B, pair benchPair, bc benchCrypt, msg int) {
	b.Helper()
	fc, err := bc.fib()
	if err != nil {
		b.Fatal(err)
	}
	gc, err := bc.kp()
	if err != nil {
		b.Fatal(err)
	}
	fcfg := fast3
	fcfg.Crypt, fcfg.DataShards, fcfg.ParityShards = fc, bc.data, bc.parity
	fcfg.SendWindow, fcfg.RecvWindow = fibkcp.DefaultSendWindow, fibkcp.DefaultRecvWindow
	if v := os.Getenv("FIB_BENCH_BATCH"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			fcfg.SendBatch = n
		}
	}

	e, closeEngine := benchEngine(b)
	defer closeEngine()

	// accepted is the server's end of the conversation, sent by the
	// goroutine accepting it.
	accepted := make(chan net.Conn, 1)
	var addr string
	if pair.fibServer {
		srv, err := fibkcp.Listen(e, "127.0.0.1:0", fibkcp.ServerConfig{Config: fcfg})
		if err != nil {
			b.Fatal(err)
		}
		defer srv.Close()
		addr = srv.Addr().String()
		go func() {
			c, err := srv.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}()
	} else {
		l, err := kcpgo.ListenWithOptions("127.0.0.1:0", gc, bc.data, bc.parity)
		if err != nil {
			b.Fatal(err)
		}
		defer l.Close()
		addr = l.Addr().String()
		go func() {
			c, err := l.AcceptKCP()
			if err != nil {
				return
			}
			tuneKcpGo(c)
			accepted <- c
		}()
	}

	b.StopTimer()
	var client net.Conn
	if pair.fibClient {
		client, err = fibkcp.Dial(e, addr, fcfg)
	} else {
		var c *kcpgo.UDPSession
		if c, err = kcpgo.DialWithOptions(addr, gc, bc.data, bc.parity); err == nil {
			tuneKcpGo(c)
			client = c
		}
	}
	if err != nil {
		b.Fatal(err)
	}
	// KCP has no handshake: the server's session starts at its peer's first
	// segment, so one message goes out before the server end is waited for.
	buf := make([]byte, msg)
	if _, err := client.Write(buf); err != nil {
		b.Fatalf("first write: %v", err)
	}
	var server net.Conn
	select {
	case server = <-accepted:
	case <-time.After(30 * time.Second):
		b.Fatal("no session accepted")
	}

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, msg)
		// A deadline, so that a stall fails the run instead of hanging it.
		_ = server.SetReadDeadline(time.Now().Add(time.Minute))
		for {
			if _, err := server.Read(buf); err != nil {
				return
			}
		}
	}()
	defer func() {
		// Ends the reader: it sees the closed session.
		client.Close()
		server.Close()
		<-readDone
	}()

	b.SetBytes(int64(msg))
	// The setup ran with the timer stopped; ResetTimer zeroes what it took
	// until StopTimer, and StartTimer starts the clock again.
	b.ResetTimer()
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		if _, err := client.Write(buf); err != nil {
			b.Fatalf("write: %v", err)
		}
	}
}

// BenchmarkCrypt is kcp-go's block crypt on one 1400-byte datagram, framed
// as its session frames it: a random nonce, the CRC32 of what follows, the
// cipher; then a decrypt and the check, as its read loop does. Its AEAD is
// not here, since that one seals rather than encrypts; fib's own crypt of
// every kind is BenchmarkCrypt in kcp/bench_test.go, whose module cannot
// take kcp-go as a dependency, and the two do the same work per datagram.
func BenchmarkCrypt(b *testing.B) {
	const packet = 1400
	for _, tc := range []struct {
		name string
		make func([]byte) (kcpgo.BlockCrypt, error)
	}{
		{"none", kcpgo.NewNoneBlockCrypt},
		{"xor", kcpgo.NewSimpleXORBlockCrypt},
		{"aes", kcpgo.NewAESBlockCrypt},
	} {
		b.Run(tc.name, func(b *testing.B) {
			bc, err := tc.make(key)
			if err != nil {
				b.Fatal(err)
			}
			buf := make([]byte, 20+packet) // nonce(16) and CRC(4), then the packet
			for i := range buf {
				buf[i] = byte(i*7 + i>>8)
			}
			b.SetBytes(packet)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = rand.Read(buf[:16])
				binary.LittleEndian.PutUint32(buf[16:], crc32.ChecksumIEEE(buf[20:]))
				bc.Encrypt(buf, buf)
				bc.Decrypt(buf, buf)
				if crc32.ChecksumIEEE(buf[20:]) != binary.LittleEndian.Uint32(buf[16:]) {
					b.Fatal("crc")
				}
			}
		})
	}
}
