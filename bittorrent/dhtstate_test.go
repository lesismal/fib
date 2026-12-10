package bittorrent

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/bittorrent/bencode"
	"github.com/lesismal/fib/bittorrent/dht"
)

// runDHTNode runs a DHT node of its own on loopback, for clients to
// bootstrap from.
func runDHTNode(t *testing.T) *dht.Node {
	t.Helper()
	ecfg := fib.DefaultConfig()
	ecfg.LogSettings = false
	engine, err := fib.New(ecfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	t.Cleanup(func() { engine.Stop(); <-done; _ = engine.Close() })
	n, err := dht.Listen(engine, "127.0.0.1:0", dht.Config{Routers: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// hasNode reports whether nodes holds addr.
func hasNode(nodes []dht.NodeInfo, addr netip.AddrPort) bool {
	return slices.ContainsFunc(nodes, func(ni dht.NodeInfo) bool { return ni.Addr == addr })
}

// waitNode waits for addr to enter the node's routing table.
func waitNode(t *testing.T, n *dht.Node, addr netip.AddrPort) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if hasNode(n.Nodes(), addr) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%v did not enter the routing table: %v", addr, n.Nodes())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestDHTStateRestart saves a client's DHT state after it bootstrapped from
// a node, and starts a client with it and no routers: the new client keeps
// the ID and its table fills from the saved node.
func TestDHTStateRestart(t *testing.T) {
	node := runDHTNode(t)
	addr := netip.MustParseAddrPort(node.LocalAddr().String())
	dir := t.TempDir()
	noRouters := func(c *Config) {
		c.DisableDHT = false
		c.DHT = dht.Config{Routers: []string{}}
	}
	first := newTestClient(t, dir, noRouters)
	// Its bootstrap, from a config without routers, is done before the
	// node is handed to it.
	select {
	case <-first.dhtReady:
	case <-time.After(10 * time.Second):
		t.Fatal("the first bootstrap did not end")
	}
	first.DHT().AddNodes(dht.NodeInfo{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := first.DHT().Bootstrap(ctx); err != nil {
		t.Fatalf("bootstrap from the node: %v", err)
	}
	waitNode(t, first.DHT(), addr)

	state, err := first.DHTState()
	if err != nil {
		t.Fatal(err)
	}
	v4, v6, err := decodeDHTState(state)
	if err != nil {
		t.Fatal(err)
	}
	if v4 == nil || v6 != nil {
		t.Fatalf("decoded state: IPv4 %v, IPv6 %v", v4 != nil, v6 != nil)
	}
	if v4.ID != first.DHT().ID() {
		t.Fatalf("state ID %v, node ID %v", v4.ID, first.DHT().ID())
	}
	if !hasNode(v4.Nodes, addr) {
		t.Fatalf("state nodes %v do not hold %v", v4.Nodes, addr)
	}
	first.Close()

	// A client of the state, with no routers: what it saves from is the
	// node of the state, not a bootstrap router.
	second, err := NewClient(Config{
		DataDir: dir, ListenAddr: "127.0.0.1:0",
		DisableLSD: true, DisableTrackers: true,
		DHT: dht.Config{Routers: []string{}}, DHTState: state,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if got := second.DHT().ID(); got != v4.ID {
		t.Fatalf("restarted ID %v, state ID %v", got, v4.ID)
	}
	// The restore bootstraps from the node of the state: wait for that
	// bootstrap to end, rather than for the node to show up by a deadline,
	// and the table is what it leaves.
	select {
	case <-second.dhtReady:
	case <-time.After(10 * time.Second):
		t.Fatal("the restarted bootstrap did not end")
	}
	if nodes := second.DHT().Nodes(); !hasNode(nodes, addr) {
		t.Fatalf("%v is not in the restored routing table: %v", addr, nodes)
	}
}

// TestDHTStateIPv6 saves and restores the IDs of both nodes, the IPv4 and
// the IPv6 one.
func TestDHTStateIPv6(t *testing.T) {
	dir := t.TempDir()
	withIPv6 := func(c *Config) {
		c.DisableDHT = false
		c.DHTIPv6 = true
		c.DHT = dht.Config{Routers: []string{}}
	}
	first := newTestClient(t, dir, withIPv6)
	if first.dht6 == nil {
		t.Skip("no IPv6 DHT node on this host")
	}
	state, err := first.DHTState()
	if err != nil {
		t.Fatal(err)
	}
	v4, v6, err := decodeDHTState(state)
	if err != nil {
		t.Fatal(err)
	}
	if v4 == nil || v6 == nil {
		t.Fatalf("decoded state: IPv4 %v, IPv6 %v", v4 != nil, v6 != nil)
	}
	first.Close()

	second, err := NewClient(Config{
		DataDir: dir, ListenAddr: "127.0.0.1:0",
		DisableLSD: true, DisableTrackers: true,
		DHTIPv6: true, DHT: dht.Config{Routers: []string{}}, DHTState: state,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if got := second.DHT().ID(); got != v4.ID {
		t.Fatalf("restarted IPv4 ID %v, state ID %v", got, v4.ID)
	}
	if second.dht6 == nil {
		t.Fatal("no restarted IPv6 node")
	}
	if got := second.dht6.ID(); got != v6.ID {
		t.Fatalf("restarted IPv6 ID %v, state ID %v", got, v6.ID)
	}
}

// TestDHTStateSkipsRouters: a state with nodes bootstraps from them, and
// its client never contacts Config.DHT.Routers.
func TestDHTStateSkipsRouters(t *testing.T) {
	node := runDHTNode(t)
	addr := netip.MustParseAddrPort(node.LocalAddr().String())
	// A router that records what it is sent.
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	contacted := make(chan struct{}, 4)
	go func() {
		buf := make([]byte, 1500)
		for {
			if _, _, err := pc.ReadFrom(buf); err != nil {
				return
			}
			select {
			case contacted <- struct{}{}:
			default:
			}
		}
	}()
	id := dht.RandomID()
	v4, err := dht.State{ID: id, Nodes: []dht.NodeInfo{{ID: node.ID(), Addr: addr}}}.MarshalBencode()
	if err != nil {
		t.Fatal(err)
	}
	state, err := bencode.Marshal(&dhtStateBlob{Version: dhtStateVersion, V4: v4})
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(Config{
		DataDir: t.TempDir(), ListenAddr: "127.0.0.1:0",
		DisableLSD: true, DisableTrackers: true,
		DHT:      dht.Config{Routers: []string{pc.LocalAddr().String()}},
		DHTState: state,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got := c.DHT().ID(); got != id {
		t.Fatalf("ID %v, state ID %v", got, id)
	}
	waitNode(t, c.DHT(), addr)
	select {
	case <-contacted:
		t.Fatal("the client contacted the routers with a state")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestDHTStateUnusable reports a state that cannot be used and starts from
// the routers as without it.
func TestDHTStateUnusable(t *testing.T) {
	newer, err := bencode.Marshal(&dhtStateBlob{Version: dhtStateVersion + 1})
	if err != nil {
		t.Fatal(err)
	}
	notState, err := bencode.Marshal(&dhtStateBlob{Version: 1, V4: []byte("de")})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"not bencode": []byte("not a state"),
		"no version":  []byte("de"),
		"newer":       newer,
		"bad node":    notState,
	}
	for name, state := range cases {
		t.Run(name, func(t *testing.T) {
			errs := make(chan error, 1)
			c, err := NewClient(Config{
				DataDir: t.TempDir(), ListenAddr: "127.0.0.1:0",
				DisableLSD: true, DisableTrackers: true,
				DHT: dht.Config{Routers: []string{}}, DHTState: state,
				OnEvent: func(e Event) {
					if e.Type == EventError {
						select {
						case errs <- e.Err:
						default:
						}
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			select {
			case got := <-errs:
				if !errors.Is(got, ErrDHTState) {
					t.Fatalf("event error %v, want ErrDHTState", got)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no error event")
			}
			if c.DHT() == nil {
				t.Fatal("no DHT node")
			}
		})
	}
}

// TestDHTStateDisabled: a client without the DHT has no state to save, and
// ignores one given.
func TestDHTStateDisabled(t *testing.T) {
	c := newTestClient(t, t.TempDir())
	if state, err := c.DHTState(); state != nil || err != nil {
		t.Fatalf("state of a client without the DHT: %v, %v", state, err)
	}
	if v4, v6, err := decodeDHTState(nil); v4 != nil || v6 != nil || err != nil {
		t.Fatalf("decode of no state: %v, %v, %v", v4, v6, err)
	}
}
