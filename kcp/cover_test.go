package kcp

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/lesismal/fib"
)

// block4 is a cipher.Block of 4-byte blocks, which kcp-go has no CFB for.
type block4 struct{}

func (block4) BlockSize() int          { return 4 }
func (block4) Encrypt(dst, src []byte) { copy(dst, src) }
func (block4) Decrypt(dst, src []byte) { copy(dst, src) }

func TestCryptErrors(t *testing.T) {
	if _, err := NewBlockCrypt(block4{}); err == nil {
		t.Fatal("4-byte blocks accepted")
	}
	short := make([]byte, 5)
	if _, err := NewAESCrypt(short); err == nil {
		t.Fatal("AES with a 5-byte key")
	}
	if _, err := NewTripleDESCrypt(short); err == nil {
		t.Fatal("3DES with a 5-byte key")
	}
	if _, err := NewAESGCMCrypt(short); err == nil {
		t.Fatal("AES-GCM with a 5-byte key")
	}
	for _, name := range []string{"aes", "aes-128-gcm"} {
		c, err := NewCrypt(name, bytes.Repeat([]byte{1}, 32))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.open(make([]byte, 3)); err != errCrypt {
			t.Fatalf("%s: a 3-byte datagram opened: %v", name, err)
		}
	}
	if open(nil, []byte{1, 2, 3}) != nil {
		t.Fatal("a datagram shorter than a FEC header opened")
	}
}

func TestFECErrors(t *testing.T) {
	if _, err := newFramer(nil, 200, 100); err == nil {
		t.Fatal("FEC of 300 shards")
	}
	if _, err := newFECDecoder(200, 100); err == nil {
		t.Fatal("FEC decoder of 300 shards")
	}
	if _, err := NewServer(ServerConfig{Config: Config{DataShards: 200, ParityShards: 100}}); err == nil {
		t.Fatal("server with FEC of 300 shards")
	}
	if _, err := newSession(Config{DataShards: 200, ParityShards: 100}, 1, netip.AddrPort{}); err == nil {
		t.Fatal("session with FEC of 300 shards")
	}
}

func fecShard(seqid uint32, typ uint16, payload ...byte) []byte {
	b := make([]byte, fecHeaderSize, fecHeaderSize+len(payload))
	binary.LittleEndian.PutUint32(b, seqid)
	binary.LittleEndian.PutUint16(b[4:], typ)
	return append(b, payload...)
}

func TestFECDecoderIgnores(t *testing.T) {
	d, err := newFECDecoder(4, 2)
	if err != nil {
		t.Fatal(err)
	}
	if d.decode(fecShard(0xfffffffe, typeData, 1)) != nil || len(d.sets) != 0 {
		t.Fatal("a seqid past paws was kept")
	}
	if d.decode(fecShard(4, typeData, 1)) != nil || len(d.sets) != 0 {
		t.Fatal("a data shard at a parity index was kept")
	}
	if d.decode(fecShard(60, typeData, 1)) != nil || len(d.sets) != 1 {
		t.Fatal("set 10 not kept")
	}
	if d.decode(fecShard(0, typeData, 1)) != nil || d.sets[0] != nil {
		t.Fatal("a set far behind the newest was kept")
	}
}

func TestFECSingularMatrix(t *testing.T) {
	d, err := newFECDecoder(2, 1)
	if err != nil {
		t.Fatal(err)
	}
	// A code whose rows do not all recover the data.
	d.rs.m = gfMatrix{{1, 0}, {1, 0}, {1, 0}}
	if d.decode(fecShard(1, typeData, 2, 0, 9)) != nil {
		t.Fatal("recovered from one shard")
	}
	if d.decode(fecShard(2, typeParity, 2, 0, 9)) != nil {
		t.Fatal("recovered through a singular matrix")
	}
	rs, err := newRS(2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if rs.reconstructData([][]byte{nil, {1}, nil}, 1) == nil {
		t.Fatal("recovered 2 data shards from 1")
	}
	out := []byte{5}
	mulAdd(0, []byte{7}, out)
	if out[0] != 5 {
		t.Fatal("adding 0 times a shard changed it")
	}
}

func TestFramerDecodes(t *testing.T) {
	plain, _ := newFramer(nil, 0, 0)
	withFEC, _ := newFramer(nil, 2, 1)
	pkt := make([]byte, Overhead)
	var got [][]byte
	input := func(p []byte) { got = append(got, p) }
	for _, f := range []*framer{plain, withFEC} {
		got = nil
		f.decode(fecShard(0, typeData), input) // no size field
		f.decode(fecShard(0, typeOOB, 1, 2, 3), input)
		if len(got) != 0 {
			t.Fatalf("%d packets from a short shard and OOB data", len(got))
		}
		f.decode(fecShard(0, typeData, append([]byte{Overhead + 2, 0}, pkt...)...), input)
		if len(got) != 1 || len(got[0]) != Overhead {
			t.Fatalf("data shard: %d packets", len(got))
		}
	}
}

func TestKCPEdges(t *testing.T) {
	k := New(1, func([]byte) {})
	if k.SetMTU(Overhead) || k.SetMTU(1<<16+1) {
		t.Fatal("MTU out of range accepted")
	}
	if !k.SetMTU(3000) || k.incr != k.mss {
		t.Fatalf("incr %d after a larger MTU, mss %d", k.incr, k.mss)
	}

	var pkts [][]byte
	a := New(1, func(p []byte) { pkts = append(pkts, append([]byte(nil), p...)) })
	b := New(1, func([]byte) {})
	_ = a.Send([]byte("0123456789"))
	a.Flush(0)
	for _, p := range pkts {
		if err := b.Input(p, 1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Recv(make([]byte, 5)); err != ErrShortBuffer {
		t.Fatalf("recv into a short buffer: %v", err)
	}
	// An acknowledgement of sn 0 that does not move una past it.
	ack := appendHeader(nil, 1, cmdAck, 0, 128, 0, 0, 0, 0)
	if err := a.Input(ack, 5); err != nil {
		t.Fatal(err)
	}
	if a.WaitSend() != 0 || a.sndUna != 1 {
		t.Fatalf("after its ack: %d waiting, una %d", a.WaitSend(), a.sndUna)
	}
}

func peerPackets(t *testing.T, conv uint32, msg []byte) [][]byte {
	t.Helper()
	var pkts [][]byte
	k := New(conv, func(p []byte) { pkts = append(pkts, append([]byte(nil), p...)) })
	if err := k.Send(msg); err != nil {
		t.Fatal(err)
	}
	k.Flush(0)
	return pkts
}

func TestSessionWithoutSocket(t *testing.T) {
	remote := netip.MustParseAddrPort("127.0.0.1:9")
	s, err := newSession(Config{WriteQueue: 1}, 1, remote)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.LocalAddr() != nil || s.RemoteAddrPort() != remote || s.RemoteAddr().String() != remote.String() {
		t.Fatalf("addresses %v %v %v", s.LocalAddr(), s.RemoteAddr(), s.RemoteAddrPort())
	}
	msg := bytes.Repeat([]byte("abcdefghij"), 10)
	s.input(nil, peerPackets(t, 1, msg)...)
	// A message larger than the buffer is read in parts.
	got := make([]byte, 0, len(msg))
	buf := make([]byte, 30)
	for len(got) < len(msg) {
		n, err := s.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, buf[:n]...)
	}
	if !bytes.Equal(got, msg) {
		t.Fatal("message differs")
	}
	if err := s.SetDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read past the deadline: %v", err)
	}
	// One segment fills the write queue; nobody acknowledges it.
	_ = s.SetWriteDeadline(time.Time{})
	if _, err := s.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	_ = s.SetWriteDeadline(time.Now().Add(-time.Second))
	if _, err := s.Write([]byte("b")); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("write past the deadline: %v", err)
	}

	s.closeWith(ErrDeadLink)
	if _, err := s.Read(buf); err != ErrDeadLink {
		t.Fatalf("read on a dead link: %v", err)
	}
	if err := s.Send([]byte("x")); err != ErrDeadLink {
		t.Fatalf("send on a dead link: %v", err)
	}
	s.input(nil, peerPackets(t, 1, msg)...) // dropped
	if s.k.PeekSize() >= 0 {
		t.Fatal("a closed session read input")
	}
}

func TestConfigErrors(t *testing.T) {
	e := startEngine(t)
	if _, err := Dial(e, "127.0.0.1", Config{}); err == nil {
		t.Fatal("dialed an address without a port")
	}
	if _, err := Dial(e, "127.0.0.1:9", Config{MTU: 10}); err == nil {
		t.Fatal("dialed with an MTU of 10")
	}
	if _, err := NewServer(ServerConfig{Config: Config{MTU: 10}}); err == nil {
		t.Fatal("server with an MTU of 10")
	}
	// The crypt's header leaves no room for a segment: NewServer refuses
	// what every session would.
	aes, _ := NewCrypt("aes", bytes.Repeat([]byte{1}, 32))
	if _, err := NewServer(ServerConfig{Config: Config{MTU: Overhead + 10, Crypt: aes}}); err == nil {
		t.Fatal("server whose sessions cannot start")
	}
	if _, err := Listen(e, "127.0.0.1:0", ServerConfig{Config: Config{MTU: 10}}); err == nil {
		t.Fatal("listened with an MTU of 10")
	}
	if _, err := Listen(e, "127.0.0.1", ServerConfig{}); err == nil {
		t.Fatal("listened at an address without a port")
	}
	srv, err := NewServer(ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	srv.OnPriorityData(nil, nil)
	clientHandler{}.OnPriorityData(nil, nil)
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, ok := peekConv(make([]byte, 10)); ok {
		t.Fatal("a conversation in 10 bytes")
	}
}

func TestDialStoppedEngine(t *testing.T) {
	cfg := fib.DefaultConfig()
	cfg.LogSettings = false
	e, err := fib.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Run() }()
	e.Stop()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("engine did not stop")
	}
	defer e.Close()
	if _, err := Dial(e, "127.0.0.1:9", Config{}); err == nil {
		t.Fatal("dialed on a stopped engine")
	}
}

func TestDialIPv6(t *testing.T) {
	e := startEngine(t)
	c, err := Dial(e, "[::1]:9", Config{})
	if err != nil {
		t.Skipf("no IPv6 loopback: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

// until polls cond for up to 5 seconds.
func until(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !cond(); {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func dialAndWrite(t *testing.T, e *fib.Engine, addr string) *Session {
	t.Helper()
	c, err := DialConv(e, addr, 0, Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	return c
}

func sessionConn(s *Session) *fib.Connection {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fc
}

func TestServerHandlerCalls(t *testing.T) {
	e := startEngine(t)
	srv, err := NewServer(ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := srv.Addr().(*net.UDPAddr); !ok || a.Port != 0 {
		t.Fatalf("address before any session: %v", srv.Addr())
	}
	i, err := e.AddBinding(fib.Binding{Network: "udp", Addr: "127.0.0.1:0", Handler: srv})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = srv.Close()
		_ = e.RemoveBinding(i)
	}()
	addrs, err := e.BindingAddrs(i)
	if err != nil || len(addrs) == 0 {
		t.Fatalf("binding addresses %v: %v", addrs, err)
	}
	c1 := dialAndWrite(t, e, addrs[0].String())
	until(t, "the first session", func() bool { return len(srv.Sessions()) == 1 })
	if srv.Addr().String() != addrs[0].String() {
		t.Fatalf("server address %v, want the binding's %v", srv.Addr(), addrs[0])
	}
	s1 := srv.Sessions()[0]
	fc1 := sessionConn(s1)

	// A datagram too short to open, and one from another address.
	srv.OnData(fc1, []byte{1, 2, 3})
	clientHandler{c1}.OnData(fc1, []byte{1, 2, 3})
	clientHandler{c1}.OnData(sessionConn(c1), []byte{1, 2, 3})
	if len(srv.Sessions()) != 1 {
		t.Fatal("a short datagram changed the sessions")
	}

	srv.OnEngineClose(fc1)
	if _, err := s1.Read(make([]byte, 1)); err != nil && err != io.EOF {
		t.Fatalf("read once the engine closed: %v", err)
	}
	until(t, "the first session to go", func() bool { return len(srv.Sessions()) == 0 })
	srv.OnClose(fc1, nil) // its session is gone

	_ = c1.Close()
	dialAndWrite(t, e, addrs[0].String())
	until(t, "the second session", func() bool { return len(srv.Sessions()) == 1 })
	s2 := srv.Sessions()[0]
	srv.OnClose(sessionConn(s2), nil)
	if _, err := s2.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("write once fib closed the connection: %v", err)
	}
}

func TestServerAcceptRules(t *testing.T) {
	e := startEngine(t)
	asked := make(chan uint32, 64)
	srv, err := Listen(e, "127.0.0.1:0", ServerConfig{
		AcceptBacklog: 1,
		Accept: func(_ netip.AddrPort, conv uint32) bool {
			select {
			case asked <- conv:
			default:
			}
			return conv != 7
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	addr := srv.Addr().String()
	waitAsked := func(conv uint32) {
		t.Helper()
		timeout := time.After(5 * time.Second)
		for {
			select {
			case c := <-asked:
				if c == conv {
					return
				}
			case <-timeout:
				t.Fatalf("conversation %d never asked for", conv)
			}
		}
	}

	refused, err := DialConv(e, addr, 7, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer refused.Close()
	_, _ = refused.Write([]byte("x"))
	waitAsked(7)

	first, err := DialConv(e, addr, 8, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	_, _ = first.Write([]byte("x"))
	until(t, "the session in the backlog", func() bool { return len(srv.accepts) == 1 })

	// The backlog is full: nobody accepts.
	second, err := DialConv(e, addr, 9, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	_, _ = second.Write([]byte("x"))
	waitAsked(9)
	waitAsked(9) // its retransmission: the first try has finished
	if n := len(srv.Sessions()); n != 1 {
		t.Fatalf("%d sessions, want the backlog's 1", n)
	}
	// Close closes the session waiting in the backlog.
	queued := srv.Sessions()[0]
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := queued.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("write on a session the server closed: %v", err)
	}
}

func TestServerOnSession(t *testing.T) {
	e := startEngine(t)
	got := make(chan *Session, 1)
	srv := echoServer(t, e, ServerConfig{OnSession: func(s *Session) {
		select {
		case got <- s:
		default:
		}
	}})
	dialAndWrite(t, e, srv.Addr().String())
	select {
	case s := <-got:
		if s.Conv() != 0 {
			t.Fatalf("conversation %d", s.Conv())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSession not called")
	}
}

// A datagram whose FEC header says data but that ends before the size
// field, or before a whole segment, carries no conversation, and does not
// disturb the session of its address.
func TestServerShortFECDatagram(t *testing.T) {
	for _, b := range [][]byte{
		{0, 0, 0, 0, 0xf1, 0},
		{0, 0, 0, 0, 0xf1, 0, 0},
		{0, 0, 0, 0, 0xf1, 0, 0, 0},
		{0, 0, 0, 0, 0xf2, 0, 0},
		{1, 2, 3},
	} {
		if _, _, _, ok := peekConv(b); ok {
			t.Fatalf("a conversation in % x", b)
		}
	}
	e := startEngine(t)
	srv := echoServer(t, e, ServerConfig{})
	c := dialAndWrite(t, e, srv.Addr().String())
	until(t, "the session", func() bool { return len(srv.Sessions()) == 1 })
	s := srv.Sessions()[0]
	fc := sessionConn(s)
	srv.OnDatagrams(fc, [][]byte{{0, 0, 0, 0, 0xf1, 0}, {0, 0, 0, 0, 0xf1, 0, 0}})
	srv.OnData(fc, []byte{0, 0, 0, 0, 0xf1, 0})
	clientHandler{c}.OnData(sessionConn(c), []byte{0, 0, 0, 0, 0xf1, 0, 0})
	if ss := srv.Sessions(); len(ss) != 1 || ss[0] != s {
		t.Fatalf("sessions %v", ss)
	}
	// Both ends still talk.
	buf := make([]byte, 5)
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "hello" {
		t.Fatalf("echo %q: %v", buf, err)
	}
}

// A conversation's start whose segment claims more data than it carries
// does not start a session.
func TestServerMalformedStart(t *testing.T) {
	e := startEngine(t)
	srv := echoServer(t, e, ServerConfig{})
	pc, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	p := peerPackets(t, 5, []byte("x"))[0]
	binary.LittleEndian.PutUint32(p[20:], 1000)
	if _, err := pc.WriteToUDP(p, srv.Addr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if n := len(srv.Sessions()); n != 0 {
		t.Fatalf("%d sessions from a malformed start", n)
	}
	converse(t, srv, pc, 5)
}
