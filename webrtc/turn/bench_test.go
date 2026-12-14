package turn

import (
	"bytes"
	"net/netip"
	"testing"
	"time"
)

// Benchmarks for a TURN server's per-packet work: what it does with a
// ChannelData message from a client, and with a datagram a peer sends to the
// relay. The server's Send hands each datagram to the host, so the benchmarks
// measure the server's own work, not a socket's.

// benchRelay is the relay a benchmark server hands out: it counts the packets
// the server relays to the peer, and allocates nothing.
type benchRelay struct {
	addr netip.AddrPort
	sent int
}

func (r *benchRelay) Addr() netip.AddrPort                 { return r.addr }
func (r *benchRelay) SendTo(peer netip.AddrPort, b []byte) { r.sent++ }
func (r *benchRelay) Close()                               {}

// benchServer is a Server an allocation made, with a channel bound to
// peerAddr, so that both directions of a relayed packet are one call.
type benchServer struct {
	s     *Server
	relay *benchRelay
	out   [][]byte
	// collect is set while the setup drives the server: its sends are then
	// kept in out for the client. During measurement they are only counted,
	// so that what the benchmark reports is the server's work.
	collect  bool
	toClient int
	tuple    FiveTuple
	now      time.Time
	// channel is the number bound to peerAddr.
	channel uint16
}

// newBenchServer drives a Client against a fresh Server until the server holds
// an allocation for clientAddr with a channel to peerAddr bound, and returns
// it. What the server sends the client is collected in out and dropped.
func newBenchServer(b *testing.B) *benchServer {
	b.Helper()
	h := &benchServer{
		relay: &benchRelay{addr: netip.MustParseAddrPort("203.0.113.1:50000")},
		tuple: FiveTuple{Client: clientAddr, Server: serverAddr},
		now:   time.Unix(1_700_000_000, 0),
	}
	config := ServerConfig{
		Realm: testRealm,
		Auth:  StaticAuth(testRealm, map[string]string{testUser: testPass}),
		Send: func(t FiveTuple, b []byte) {
			if h.collect {
				h.out = append(h.out, bytes.Clone(b))
				return
			}
			h.toClient += len(b)
		},
		AllocateRelay: func(t FiveTuple, user string, ipv6 bool, done func(Relay, error)) {
			done(h.relay, nil)
		},
	}
	s, err := NewServer(config)
	if err != nil {
		b.Fatal(err)
	}
	h.s = s
	h.collect = true
	var pending [][]byte
	c, err := NewClient(ClientConfig{
		Server: serverAddr, Username: testUser, Password: testPass, BindChannels: true,
		Send: func(to netip.AddrPort, b []byte) { pending = append(pending, bytes.Clone(b)) },
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := c.Allocate(h.now); err != nil {
		b.Fatal(err)
	}
	h.pump(b, c, &pending)
	// The first send to a peer's address creates the permission it needs and
	// binds the channel, so the packets after it are ChannelData.
	if err := c.SendTo(peerAddr, []byte("warm")); err != nil {
		b.Fatal(err)
	}
	h.pump(b, c, &pending)
	channel := c.chans[peerAddr]
	if channel == nil || !channel.bound {
		b.Fatal("no channel bound to the peer")
	}
	if h.relay.sent == 0 {
		b.Fatal("setup relayed nothing to the peer")
	}
	h.channel = channel.number
	h.collect = false
	h.out = nil
	return h
}

// pump hands the client's datagrams to the server and the server's back to the
// client until neither has any left.
func (h *benchServer) pump(tb testing.TB, c *Client, pending *[][]byte) {
	tb.Helper()
	for range 64 {
		moved := false
		for len(*pending) > 0 {
			datagram := (*pending)[0]
			*pending = (*pending)[1:]
			if err := h.s.HandlePacket(h.tuple, datagram, h.now); err != nil {
				tb.Fatalf("the server refused a datagram: %v", err)
			}
			moved = true
		}
		for len(h.out) > 0 {
			datagram := h.out[0]
			h.out = h.out[1:]
			if _, _, ok := c.HandlePacket(serverAddr, datagram, h.now); !ok {
				tb.Fatal("the client got a datagram that was not the server's")
			}
			moved = true
		}
		if !moved {
			return
		}
	}
	tb.Fatal("the exchange with the server did not settle")
}

// BenchmarkRelayChannelData measures the server's work per packet a client
// sends to its peer through a bound channel: the ChannelData message's decode,
// the allocation lookup and the relay's SendTo.
func BenchmarkRelayChannelData(b *testing.B) {
	h := newBenchServer(b)
	payload := bytes.Repeat([]byte("x"), 1200)
	datagram := AppendChannelData(nil, h.channel, payload)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if err := h.s.HandlePacket(h.tuple, datagram, h.now); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRelayPeerToClient measures the server's work per datagram a peer
// sends to a relay: the allocation lookup, the ChannelData message's build and
// the Send that hands it to the client's socket.
func BenchmarkRelayPeerToClient(b *testing.B) {
	h := newBenchServer(b)
	payload := bytes.Repeat([]byte("x"), 1200)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if err := h.s.HandleRelayPacket(h.relay.addr, peerAddr, payload, h.now); err != nil {
			b.Fatal(err)
		}
	}
}
