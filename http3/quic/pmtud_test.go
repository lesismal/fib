package quic

import (
	"bytes"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"
)

// pathAddr is a path's peer address that is not a *net.UDPAddr, as a custom
// PacketConn or an in-memory test path has: only its network string can say
// whether it is IPv4.
type pathAddr string

func (a pathAddr) Network() string { return string(a) }
func (a pathAddr) String() string  { return string(a) }

// maxDatagramFor gives an IPv4 path what an Ethernet MTU of 1500 bytes leaves
// for UDP over IPv4, 1472 bytes, and an IPv6 or unidentifiable path what it
// leaves over IPv6, 1452, which every IP path carries.
func TestMaxDatagramFor(t *testing.T) {
	for _, tc := range []struct {
		name   string
		remote net.Addr
		want   int
	}{
		{"IPv4", &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 443}, maxDatagramLimit},
		{"IPv4 as 16-byte IP", &net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 443}, maxDatagramLimit},
		{"IPv6", &net.UDPAddr{IP: net.ParseIP("2001:db8::1"), Port: 443}, maxDatagramIPv6},
		{"IPv6 zone", &net.UDPAddr{IP: net.ParseIP("fe80::1"), Port: 443, Zone: "en0"}, maxDatagramIPv6},
		{"UDPAddr without an IP", &net.UDPAddr{Port: 443}, maxDatagramIPv6},
		{"nil UDPAddr", (*net.UDPAddr)(nil), maxDatagramIPv6},
		{"udp4 network", pathAddr("udp4"), maxDatagramLimit},
		{"udp network", pathAddr("udp"), maxDatagramIPv6},
		{"nil", nil, maxDatagramIPv6},
	} {
		if got := maxDatagramFor(tc.remote); got != tc.want {
			t.Errorf("%s: maxDatagramFor(%v) = %d, want %d", tc.name, tc.remote, got, tc.want)
		}
	}
}

// A connection clamps what its config allows to what its path carries: 1472
// bytes on IPv4, 1452 on IPv6 and on a path not identifiable as IPv4, both
// for what it sends and for what discovery looks for.
func TestPathDatagramLimitClampsConfig(t *testing.T) {
	for _, tc := range []struct {
		name   string
		remote net.Addr
		want   int
	}{
		{"IPv4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, maxDatagramLimit},
		{"IPv6", &net.UDPAddr{IP: net.IPv6loopback, Port: 1}, maxDatagramIPv6},
		{"unidentified", nil, maxDatagramIPv6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pc, _ := newPipe()
			pc.df = true
			c := newConn(pc, tc.remote, Config{
				MaxDatagramSize:      maxDatagramLimit,
				MaxProbeDatagramSize: maxDatagramLimit,
			}, nil, true)
			if c.config.MaxDatagramSize != tc.want || c.config.MaxProbeDatagramSize != tc.want {
				t.Fatalf("config allows %d and probes %d, want %d and %d",
					c.config.MaxDatagramSize, c.config.MaxProbeDatagramSize, tc.want, tc.want)
			}
			// Every path (re)validation sets the size through here.
			c.setMaxDatagramLocked(maxDatagramLimit)
			if c.maxDatagram != tc.want {
				t.Fatalf("datagram size %d, want %d", c.maxDatagram, tc.want)
			}
			// Discovery clamps the size it looks for too, even when the
			// config it reads was not clamped, as after a move to a path of
			// the other family.
			c.setMaxDatagramLocked(maxDatagram)
			c.config.MaxProbeDatagramSize = maxDatagramLimit
			c.handshakeConfirmed = true
			params := defaultParams()
			c.peerParams = &params
			c.startMTUDiscoveryLocked(time.Now())
			if !c.mtu.on || c.mtu.limit != tc.want || c.mtu.probe != tc.want {
				t.Fatalf("discovery on %v, limit %d, probe %d, want %d and %d",
					c.mtu.on, c.mtu.limit, c.mtu.probe, tc.want, tc.want)
			}
		})
	}
}

// An IPv6 path gets the IPv6 limit: discovery looks for 1452 bytes, not the
// 1472 an IPv4 path of the same Ethernet MTU carries.
func TestMTUDiscoveryOnIPv6Path(t *testing.T) {
	p := newTestPairOpts(t, 0, nil, pairOpts{
		remote: &net.UDPAddr{IP: net.IPv6loopback, Port: 1},
		pipes: func(client, server *pipeEnd) {
			for _, end := range []*pipeEnd{client, server} {
				end.df = true
			}
		},
	})
	waitDatagramSize(t, p.client, maxDatagramIPv6, maxDatagramIPv6)
	waitDatagramSize(t, p.server, maxDatagramIPv6, maxDatagramIPv6)
	echoLarge(t, p, 256<<10)
}

// newMTUPair connects a client and a server over a pipe that stops
// fragmenting, each direction carrying datagrams of at most mtu bytes, or
// any when it is zero.
func newMTUPair(t *testing.T, mtu int, loss float64, configure func(client, server *Config)) *testPair {
	t.Helper()
	return newTestPairOpts(t, loss, configure, pairOpts{pipes: func(client, server *pipeEnd) {
		for _, end := range []*pipeEnd{client, server} {
			end.df, end.mtu = true, mtu
		}
	}})
}

// waitDatagramSize waits for c to settle on a datagram size within [lo, hi],
// with its search over, and returns it.
func waitDatagramSize(t *testing.T, c *Conn, lo, hi int) int {
	t.Helper()
	size := 0
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		c.mu.Lock()
		size = c.maxDatagram
		searching := c.mtu.on && c.mtu.probe > 0 && c.mtu.at.IsZero()
		c.mu.Unlock()
		if size >= lo && size <= hi && !searching {
			return size
		}
	}
	t.Fatalf("datagram size %d, want %d to %d", size, lo, hi)
	return 0
}

// echoLarge has the client send n bytes on a stream of its own and waits for
// the server's echo of them.
func echoLarge(t *testing.T, p *testPair, n int) {
	t.Helper()
	p.serverH.onData = func(s *Stream, data []byte, fin bool) { _ = s.Write(data, fin) }
	payload := bytes.Repeat([]byte("pmtud"), n/5)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(payload, true); err != nil {
		t.Fatal(err)
	}
	waitEchoed(t, p, s.ID())
	if got := p.clientH.received(s.ID()); !bytes.Equal(got, payload) {
		t.Fatalf("echo of %d bytes came back as %d", len(payload), len(got))
	}
}

// On a path that carries what the limit allows, the first probe finds it,
// and the connections send datagrams that large.
func TestMTUDiscoveryFindsLimit(t *testing.T) {
	p := newMTUPair(t, 0, 0, nil)
	serverSizes := watchSends(p.serverEnd)
	waitDatagramSize(t, p.client, maxDatagramLimit, maxDatagramLimit)
	waitDatagramSize(t, p.server, maxDatagramLimit, maxDatagramLimit)
	echoLarge(t, p, 256<<10)
	if got := slices.Max(serverSizes()); got != maxDatagramLimit {
		t.Fatalf("server's largest datagram is %d bytes, want %d", got, maxDatagramLimit)
	}
}

// On a path that carries less than the limit, the search settles within
// mtuSearchStep of what it carries, the probes lost on the way leave the
// congestion window alone, and what the connections send then gets through.
func TestMTUDiscoverySearches(t *testing.T) {
	const mtu = 1350
	p := newMTUPair(t, mtu, 0, nil)
	for _, c := range []*Conn{p.client, p.server} {
		waitDatagramSize(t, c, mtu-mtuSearchStep+1, mtu)
		c.mu.Lock()
		recovery := c.cc.recoveryStart
		c.mu.Unlock()
		if !recovery.IsZero() {
			t.Fatal("lost probes were taken for congestion")
		}
	}
	echoLarge(t, p, 256<<10)
	for _, c := range []*Conn{p.client, p.server} {
		c.mu.Lock()
		at, probe := c.mtu.at, c.mtu.probe
		c.mu.Unlock()
		// The search looks again from the top once the raise timer is up.
		if probe != maxDatagramLimit || time.Until(at) < mtuRaiseInterval-time.Minute {
			t.Fatalf("next probe of %d bytes at %v, want %d in %v", probe, time.Until(at), maxDatagramLimit, mtuRaiseInterval)
		}
	}
}

// A connection whose path cannot stop fragmenting, or whose config turns it
// off, does no discovery, and neither does one whose peer allows no more.
func TestMTUDiscoveryOff(t *testing.T) {
	cases := []struct {
		name      string
		df        bool
		configure func(client, server *Config)
	}{
		{"fragmenting path", false, nil},
		{"disabled", true, func(client, server *Config) {
			client.DisablePathMTUDiscovery, server.DisablePathMTUDiscovery = true, true
		}},
		{"limit at the size sent", true, func(client, server *Config) {
			client.MaxProbeDatagramSize, server.MaxProbeDatagramSize = maxDatagram, maxDatagram
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPairOpts(t, 0, tc.configure, pairOpts{pipes: func(client, server *pipeEnd) {
				client.df, server.df = tc.df, tc.df
			}})
			sizes := watchSends(p.serverEnd)
			echoLarge(t, p, 64<<10)
			if got := slices.Max(sizes()); got != maxDatagram {
				t.Fatalf("largest datagram %d bytes, want %d", got, maxDatagram)
			}
			for _, c := range []*Conn{p.client, p.server} {
				c.mu.Lock()
				on, size := c.mtu.on, c.maxDatagram
				c.mu.Unlock()
				if on || size != maxDatagram {
					t.Fatalf("discovery on: %v, size %d", on, size)
				}
			}
		})
	}
}

// The search goes no higher than the configured limit.
func TestMTUDiscoveryLimit(t *testing.T) {
	p := newMTUPair(t, 0, 0, func(client, server *Config) {
		client.MaxProbeDatagramSize, server.MaxProbeDatagramSize = 1300, 1300
	})
	sizes := watchSends(p.serverEnd)
	waitDatagramSize(t, p.server, 1300, 1300)
	echoLarge(t, p, 64<<10)
	if got := slices.Max(sizes()); got != 1300 {
		t.Fatalf("largest datagram %d bytes, want 1300", got)
	}
}

// Discovery keeps transfers whole on a path that loses datagrams, where
// probes are lost for no fault of their size.
func TestMTUDiscoveryWithLoss(t *testing.T) {
	p := newMTUPair(t, 1400, 0.05, nil)
	echoLarge(t, p, 256<<10)
	for _, c := range []*Conn{p.client, p.server} {
		if size := c.DatagramSize(); size > 1400 {
			t.Fatalf("datagram size %d, more than the path carries", size)
		}
	}
}

// A path that stops carrying the size a connection found is a black hole:
// the connection falls back to the size every path carries, what it sends
// gets through, and the search starts again later.
func TestMTUBlackHole(t *testing.T) {
	p := newMTUPair(t, 0, 0, nil)
	waitDatagramSize(t, p.server, maxDatagramLimit, maxDatagramLimit)
	p.serverEnd.mu.Lock()
	p.serverEnd.mtu = 1280
	p.serverEnd.mu.Unlock()
	start := time.Now()
	echoLarge(t, p, 256<<10)
	if size := p.server.DatagramSize(); size != maxDatagram {
		t.Fatalf("server's datagram size %d after a black hole, want %d", size, maxDatagram)
	}
	p.server.mu.Lock()
	at, probe := p.server.mtu.at, p.server.mtu.probe
	p.server.mu.Unlock()
	if probe != maxDatagramLimit || at.Before(start.Add(mtuBlackHoleWait)) {
		t.Fatalf("next probe of %d bytes in %v, want %d in about %v", probe, time.Until(at), maxDatagramLimit, mtuBlackHoleWait)
	}
	// The client's path still carries its datagrams, and the client's own
	// search may not have finished when the server's black hole did: the
	// check waits for it, as the server's does.
	waitDatagramSize(t, p.client, maxDatagramLimit, maxDatagramLimit)
}

// A large datagram set with Config.MaxDatagramSize on a path that does not
// carry it is a black hole too, discovery or not.
func TestMTUBlackHoleOfConfiguredSize(t *testing.T) {
	const path = 1300
	var (
		mu   sync.Mutex
		sent []int
	)
	p := newTestPairOpts(t, 0, func(client, server *Config) {
		server.MaxDatagramSize = 1400
	}, pairOpts{pipes: func(client, server *pipeEnd) {
		// The server's path drops what it does not carry, as a link with a
		// smaller MTU does, and keeps what the server tried to send over it.
		server.drop = func(d []byte) bool {
			mu.Lock()
			sent = append(sent, len(d))
			mu.Unlock()
			return len(d) > path
		}
	}})
	// The server holds the whole stream and echoes it in one send when the
	// client ends it. Echoing a chunk at a time leaves it with only what a
	// chunk holds, and the client's chunks are under what the path carries:
	// whether it ever tried a datagram too large for the path would then
	// depend on how the peer's writes happened to be paced, which is what a
	// loaded host changes.
	p.serverH.onData = func(s *Stream, data []byte, fin bool) {
		if fin {
			_ = s.Write(p.serverH.received(s.ID()), true)
		}
	}
	waitDatagramSize(t, p.server, 1400, 1400)
	payload := bytes.Repeat([]byte("pmtud"), 256<<10/5)
	s, err := p.client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(payload, true); err != nil {
		t.Fatal(err)
	}
	// The fallback is what the test is about, so wait for the connection to
	// make it and not for the echo to finish: the echo cannot finish before
	// the fallback, and waiting on the connection's own state says which of
	// the two did not happen when the test fails.
	waitDatagramSize(t, p.server, maxDatagram, maxDatagram)
	waitEchoed(t, p, s.ID())
	if got := p.clientH.received(s.ID()); !bytes.Equal(got, payload) {
		t.Fatalf("echo of %d bytes came back as %d", len(payload), len(got))
	}
	if size := p.server.DatagramSize(); size != maxDatagram {
		t.Fatalf("server's datagram size %d after a black hole, want %d", size, maxDatagram)
	}
	// The size it fell back from was one the path did not carry, not one
	// that happened to fit.
	mu.Lock()
	largest := slices.Max(append(sent, 0))
	mu.Unlock()
	if largest <= path {
		t.Fatalf("server's largest datagram is %d bytes, no larger than the path carries", largest)
	}
}

// Lost large packets make a black hole only when no large packet sent after
// them has been acknowledged: those lost to congestion are followed by some
// that were not.
func TestMTUBlackHoleByLoss(t *testing.T) {
	c := newConn(nil, nil, Config{}, nil, false)
	now := time.Now()
	c.setMaxDatagramLocked(1400)
	c.mtu.largeAcked = now
	large := func(pn uint64, sent time.Time) *sentPacket {
		return &sentPacket{pn: pn, size: 1400, time: sent, ackEliciting: true, inFlight: true}
	}
	for i := range mtuBlackHoleLosses {
		c.mtuLostLocked(large(uint64(i), now.Add(time.Duration(i+1)*time.Millisecond)), now)
	}
	// A later one acknowledged says the path carries them.
	c.mtuAckedLocked(large(10, now.Add(10*time.Millisecond)), now)
	c.mtuCheckBlackHoleLocked(now)
	if c.maxDatagram != 1400 {
		t.Fatal("losses before an acknowledged large packet made a black hole")
	}
	// Losses after it do not leave it at that, nor do those of packets the
	// path carries anyway.
	c.mtuLostLocked(&sentPacket{pn: 11, size: maxDatagram, time: now.Add(11 * time.Millisecond), ackEliciting: true}, now)
	for i := range mtuBlackHoleLosses {
		c.mtuCheckBlackHoleLocked(now)
		if c.maxDatagram != 1400 {
			t.Fatalf("black hole after %d losses", i)
		}
		c.mtuLostLocked(large(uint64(12+i), now.Add(time.Duration(12+i)*time.Millisecond)), now)
	}
	c.mtuCheckBlackHoleLocked(now)
	if c.maxDatagram != maxDatagram {
		t.Fatalf("datagram size %d after %d large packets lost, want %d", c.maxDatagram, mtuBlackHoleLosses, maxDatagram)
	}
}

// The search finds what a path carries, to within mtuSearchStep, with few
// probes, losing each size it rejects mtuProbeAttempts times, up to what the
// path's address family carries.
func TestMTUSearch(t *testing.T) {
	remotes := []net.Addr{
		&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		nil,
	}
	for _, remote := range remotes {
		limit := maxDatagramFor(remote)
		for _, pathMTU := range []int{1200, 1250, 1280, 1350, 1400, 1440, 1451, 1452, 1500} {
			c := newConn(nil, remote, Config{}, nil, false)
			now := time.Now()
			c.mtu = mtuState{on: true, limit: limit, lo: maxDatagram, hi: limit + 1, probe: limit}
			probes := 0
			for pn := uint64(0); c.mtu.probe > 0 && c.mtu.at.IsZero(); pn++ {
				if probes++; probes > 40 {
					t.Fatalf("path of %d: search does not end", pathMTU)
				}
				c.mtu.inFlight, c.mtu.probePN = true, pn
				p := &sentPacket{pn: pn, size: c.mtu.probe, mtuProbe: true, ackEliciting: true, inFlight: true}
				if p.size <= pathMTU {
					c.mtuAckedLocked(p, now)
				} else {
					c.mtuLostLocked(p, now)
				}
			}
			want := min(pathMTU, limit)
			if c.maxDatagram > want || c.maxDatagram <= want-mtuSearchStep || c.mtu.lo != c.maxDatagram {
				t.Errorf("path of %d over %v: settled on %d", pathMTU, remote, c.maxDatagram)
			}
			if probes > 25 {
				t.Errorf("path of %d: %d probes", pathMTU, probes)
			}
			if want == limit && c.mtu.probe != 0 {
				t.Errorf("path of %d over %v: searching again for %d", pathMTU, remote, c.mtu.probe)
			}
		}
	}
}

// A server that follows its client to a new address knows nothing of what
// the new path carries: it sends what every path carries until the path is
// validated, then searches it afresh.
func TestMTUDiscoveryAfterRebinding(t *testing.T) {
	p := newRebindPairWith(t, func(p *rebindPair) {
		p.a.df.Store(true)
		p.b.df.Store(true)
		p.b.mtu.Store(1300)
	})
	waitDatagramSize(t, p.server, maxDatagramLimit, maxDatagramLimit)
	p.echo(t, "before")
	p.n.current.Store(p.b)
	p.echo(t, "across")
	p.waitPath(t, p.b)
	waitDatagramSize(t, p.server, 1300-mtuSearchStep+1, 1300)
	p.echo(t, string(bytes.Repeat([]byte("after"), 20<<10)))
}

// A probe that pacing holds back on a connection with nothing else to send
// has the timer send it once pacing allows: no acknowledgement or write comes
// to send it otherwise. It used to wait for whatever woke the connection
// next, which on a quiet one could be nothing, leaving the search where it
// was.
func TestMTUProbeHeldByPacingIsSent(t *testing.T) {
	p := newMTUPair(t, 1350, 0, nil)
	c := p.client
	waitDatagramSize(t, c, 1350-mtuSearchStep+1, 1350)

	// The search is over and looks again in mtuRaiseInterval: make it due
	// now, with the pacing budget spent, so that pacing alone holds it.
	c.mu.Lock()
	if !c.rtt.hasSample {
		c.mu.Unlock()
		t.Fatal("no round-trip sample: pacing would not hold anything")
	}
	if c.sending {
		c.mu.Unlock()
		t.Fatal("the client is sending")
	}
	now := c.now()
	c.mtu.at = time.Time{}
	c.paceBudget, c.paceLast = 0, now.Add(time.Millisecond)
	c.wantFlush = true
	c.sendLocked()
	sendAt, inFlight := c.sendAt, c.mtu.inFlight
	c.mu.Unlock()
	if inFlight {
		t.Fatal("the probe was sent with no pacing budget")
	}
	if sendAt.IsZero() {
		t.Fatal("a probe held by pacing left no timer to send it")
	}

	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		c.mu.Lock()
		sent := c.mtu.inFlight || c.mtu.fails > 0 || !c.mtu.at.IsZero()
		c.mu.Unlock()
		if sent {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the probe pacing held was never sent")
		}
	}
}

// echoStall is how long an echo may make no progress before it counts as
// stuck.
const echoStall = 10 * time.Second

// waitEchoed waits for the client's stream id to finish for as long as the
// echo keeps moving, lossyStreamWait at most, rather than for a fixed time.
// A runner that freezes the process inflates the smoothed round trip of
// both connections, and pacing then spreads what is left over that round
// trip (see lossyStreamWait): the echo is slower, but nothing is wrong. An
// echo that makes no progress for echoStall fails with both connections'
// state, unless the process itself was frozen for a second or more then,
// or a round trip that long was measured on a pipe in memory, which only a
// frozen process gives.
func waitEchoed(t *testing.T, p *testPair, id uint64) {
	t.Helper()
	h := p.clientH
	progress := func() int { return len(p.serverH.received(id)) + len(h.received(id)) }
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var maxTickGap time.Duration
	last := time.Now()
	moved, movedAt := progress(), last
	giveUp := time.After(lossyStreamWait)
	for !h.finSet[id] {
		select {
		case got := <-h.finished:
			h.finSet[got] = true
		case err := <-h.closed:
			t.Fatalf("connection closed: %v", err)
		case now := <-tick.C:
			maxTickGap = max(maxTickGap, now.Sub(last))
			last = now
			if n := progress(); n != moved {
				moved, movedAt = n, now
				continue
			}
			if now.Sub(movedAt) < echoStall {
				continue
			}
			client, clientRTT := connState(p.client, id)
			server, serverRTT := connState(p.server, id)
			msg := fmt.Sprintf("stream %d made no progress for %v, %d bytes received in all; client: %s; server: %s; longest ticker gap %v",
				id, echoStall, moved, client, server, maxTickGap)
			if maxTickGap >= time.Second || max(clientRTT, serverRTT) >= time.Second {
				t.Skip("the runner stalled the process: " + msg)
			}
			t.Fatal(msg)
		case <-giveUp:
			t.Fatalf("stream %d not finished after %v, still moving", id, lossyStreamWait)
		}
	}
}

// connState describes what c is waiting on to send, for a test that found
// a transfer stuck, and returns its smoothed round trip too.
func connState(c *Conn, id uint64) (string, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	at := func(t time.Time) string {
		if t.IsZero() {
			return "-"
		}
		return t.Sub(now).Round(time.Microsecond).String()
	}
	stream := "gone"
	if s := c.streamByID(id); s != nil {
		stream = fmt.Sprintf("sent %d of %d, peer allows %d, received %d, allows %d",
			s.send.next, s.send.end(), s.sendMax, s.recv.offset, s.recvMax)
	}
	return fmt.Sprintf("closed %v, srtt %v, cwnd %d, in flight %d, datagram %d, pace budget %d, "+
		"sendAt %s, timer %s, loss %s, flush %s, wantFlush %v, sending %v, dispatching %v, awaited %d, blocked %v, "+
		"queued streams %d, data sent %d of %d allowed, received %d of %d allowed, stream %s",
		c.closed, c.rtt.smoothed, c.cc.cwnd, c.cc.bytesInFlight, c.maxDatagram, c.paceBudget,
		at(c.sendAt), at(c.timerAt), at(c.lossDeadline), at(c.flushDeadline), c.wantFlush, c.sending, c.dispatching, c.awaited, c.blocked != nil,
		len(c.sendQueue), c.sentData, c.peerMaxData, c.recvData, c.recvMaxData, stream), c.rtt.smoothed
}
