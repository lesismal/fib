package dht

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha1"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/bittorrent/bencode"
	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bufferpool"
)

// remoteID is the ID a fake remote node at a answers with.
func remoteID(a netip.AddrPort) ID { return ID(sha1.Sum([]byte(a.String()))) }

// newFakeNode returns a Node whose queries go to respond, on a goroutine of
// the test's, which answers each as the node at its address would; a nil
// answer is silence.
func newFakeNode(t *testing.T, cfg Config, respond func(to netip.AddrPort, q *msg) *msg) *Node {
	t.Helper()
	type packet struct {
		to netip.AddrPort
		b  []byte
	}
	ch := make(chan packet, 1024)
	done := make(chan struct{})
	cfg.Send = func(to netip.AddrPort, b []byte) {
		select {
		case ch <- packet{to, b}:
		default:
		}
	}
	if cfg.Routers == nil {
		cfg.Routers = []string{}
	}
	if cfg.QueryRate == 0 {
		cfg.QueryRate = -1
	}
	if cfg.QueryTimeout == 0 {
		cfg.QueryTimeout = 2 * time.Second
	}
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case p := <-ch:
				q, err := parseMsg(p.b)
				if err != nil || q.Y != "q" || respond == nil {
					continue
				}
				if r := respond(p.to, q); r != nil {
					r.T = q.T
					if r.Y == "" {
						r.Y = "r"
					}
					n.HandleDatagram(p.to, r.encode())
				}
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = n.Close()
		close(done)
		wg.Wait()
	})
	return n
}

// rawNode is a Node whose datagrams the test reads.
type rawNode struct {
	*Node
	out chan []byte
}

func newRawNode(t *testing.T, cfg Config) *rawNode {
	t.Helper()
	out := make(chan []byte, 256)
	cfg.Send = func(_ netip.AddrPort, b []byte) {
		select {
		case out <- b:
		default:
		}
	}
	if cfg.Routers == nil {
		cfg.Routers = []string{}
	}
	cfg.QueryRate = -1
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return &rawNode{Node: n, out: out}
}

// ask hands the node a query from from and returns its answer, nil if none:
// the node answers on the goroutine that hands it the query.
func (r *rawNode) ask(from netip.AddrPort, q string, a *args) *msg {
	for len(r.out) > 0 {
		<-r.out
	}
	m := &msg{T: "tq", Y: "q", Q: q, A: a}
	if a.ID == nil {
		id := remoteID(from)
		a.ID = id[:]
	}
	r.HandleDatagram(from, m.encode())
	for {
		select {
		case b := <-r.out:
			if rm, err := parseMsg(b); err == nil && rm.T == m.T && rm.Y != "q" {
				return rm
			}
		default:
			return nil
		}
	}
}

func (r *rawNode) token(from netip.AddrPort) []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tokens.make(from.Addr())
}

var (
	peerA = netip.MustParseAddrPort("11.0.0.1:6881")
	peerB = netip.MustParseAddrPort("11.0.0.2:6881")
	peerC = netip.MustParseAddrPort("11.0.0.3:6881")
	peer6 = netip.MustParseAddrPort("[2001:db8::1]:6881")
)

func errCode(m *msg) int {
	if m == nil || m.Y != "e" || m.E == nil {
		return 0
	}
	return m.E.Code
}

func TestIDHelpers(t *testing.T) {
	id := RandomID()
	got, err := ParseID(id.String())
	if err != nil || got != id {
		t.Fatal(got, err)
	}
	if _, err := ParseID("abc"); err == nil {
		t.Fatal("short ID parsed")
	}
	if _, err := ParseID(strings.Repeat("zz", 20)); err == nil {
		t.Fatal("non-hex ID parsed")
	}
	if !id.Xor(id).IsZero() || id.Xor(ID{}) != id {
		t.Fatal("xor")
	}
	far := id
	far[0] ^= 0x80
	if !id.Closer(id, far) || id.Closer(far, id) || id.cmpDistance(far, far) != 0 {
		t.Fatal("closer")
	}
	if commonPrefixLen(id, id) != 160 {
		t.Fatal("prefix of equal IDs")
	}
	if s := (NodeInfo{ID: id, Addr: peerA}).String(); s != id.String()+"@"+peerA.String() {
		t.Fatal(s)
	}
	// Port 0 and unspecified addresses are left out.
	b := appendCompactNodes(nil, []NodeInfo{{ID: id, Addr: peerA}, {ID: id, Addr: netip.AddrPortFrom(peerA.Addr(), 0)}}, false)
	if nodes, err := parseCompactNodes(b, false); err != nil || len(nodes) != 1 {
		t.Fatal(nodes, err)
	}
	// Equal IDs sort by address.
	nodes := []NodeInfo{{ID: id, Addr: peerB}, {ID: id, Addr: peerA}}
	sortNodes(id, nodes)
	if nodes[0].Addr != peerA {
		t.Fatal(nodes)
	}
}

func TestKRPCHelpers(t *testing.T) {
	if s := (&Error{Code: 203, Msg: "x"}).Error(); s != "dht: remote error 203: x" {
		t.Fatal(s)
	}
	var e Error
	if e.UnmarshalBencode([]byte("i5e")) == nil {
		t.Fatal("an integer decoded as an error list")
	}
	m, err := parseMsg([]byte("d1:t2:aa1:y1:ee"))
	if err != nil || m.E == nil || m.E.Code != ErrCodeGeneric {
		t.Fatal(m, err)
	}
	id := RandomID()
	if got, ok := (&msg{R: &ret{ID: id[:]}}).sender(); !ok || got != id {
		t.Fatal("sender of a response")
	}
	if _, ok := (&msg{A: &args{ID: []byte("short")}}).sender(); ok {
		t.Fatal("short id accepted")
	}
	if !(&args{Want: []string{"n4", "n6"}}).wants(true, false) || (&args{Want: []string{"n4"}}).wants(true, false) {
		t.Fatal("wants")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("encoding an invalid raw value did not panic")
		}
	}()
	(&msg{T: "t", Y: "q", Q: "put", A: &args{V: bencode.RawMessage("zz")}}).encode()
}

func TestStateUnmarshalErrors(t *testing.T) {
	id := RandomID()
	for _, b := range []string{
		"i1e",
		"d2:id3:abce",
		"d2:id20:" + string(id[:]) + "5:nodes3:abce",
		"d2:id20:" + string(id[:]) + "6:nodes63:abce",
	} {
		var s State
		if s.UnmarshalBencode([]byte(b)) == nil {
			t.Fatalf("%q decoded", b)
		}
	}
}

func TestItemErrors(t *testing.T) {
	if _, err := NewImmutableItem(make(chan int)); err == nil {
		t.Fatal("unencodable immutable value")
	}
	_, key, _ := ed25519.GenerateKey(nil)
	if _, err := NewMutableItem(make(chan int), nil, 1, key); err == nil {
		t.Fatal("unencodable mutable value")
	}
	if (&Item{}).Verify() == nil {
		t.Fatal("empty value verified")
	}
	big := bencodeString(MaxItemValue + 10)
	if (&Item{V: big}).Verify() != ErrItemTooBig {
		t.Fatal("too big")
	}
	if (&Item{V: bencode.RawMessage("i1e"), Seq: 1}).Verify() == nil {
		t.Fatal("immutable item with a seq verified")
	}
	if _, err := NewMutableItem(1, make([]byte, MaxItemSalt+1), 1, key); err != ErrItemSaltTooBig {
		t.Fatal(err)
	}

	// A full store drops the stalest item; expire drops the old ones.
	s := &itemStore{items: map[ID]*storedItem{}, max: 2}
	now := time.Now()
	var items []*Item
	for i := range 3 {
		it, _ := NewImmutableItem(i)
		items = append(items, it)
		if err := s.put(it, nil, now.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.items) != 2 || s.get(items[0].Target(), now) != nil {
		t.Fatal("the stalest item was not dropped")
	}
	s.expire(now.Add(ItemTTL + 1500*time.Millisecond))
	if len(s.items) != 1 || s.get(items[2].Target(), now) == nil {
		t.Fatal("expire", len(s.items))
	}
}

func bencodeString(n int) bencode.RawMessage {
	return bencode.RawMessage(strconv.Itoa(n) + ":" + strings.Repeat("x", n))
}

func TestStoreBounds(t *testing.T) {
	now := time.Now()
	tk := newTokens(now)
	cur := tk.cur
	tk.rotate(now.Add(time.Second))
	if tk.cur != cur {
		t.Fatal("rotated early")
	}

	s := newPeerStore(10, 1000)
	ih := RandomID()
	for i := range 200 {
		s.add(ih, netip.AddrPortFrom(netip.AddrFrom4([4]byte{11, 1, byte(i >> 8), byte(i)}), 1), now)
		s.add(RandomID(), peerA, now)
	}
	if got := s.get(ih, 10, false, now); len(got) != 10 {
		t.Fatal(len(got))
	}
	if got, num := s.sample(3); len(got) != 3 || num != 10 {
		t.Fatal(len(got), num)
	}

	// Past maxRateIPs the limiter forgets the IPs whose buckets refilled,
	// and all of them when none did.
	r := rateLimiter{rate: 1, burst: 5, ips: map[netip.Addr]*ipBucket{}}
	fill := func(at time.Time) {
		for i := range maxRateIPs {
			r.allow(netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}), at)
		}
	}
	fill(now)
	r.allow(netip.AddrFrom4([4]byte{12, 0, 0, 1}), now.Add(time.Hour))
	if len(r.ips) != 1 {
		t.Fatal("refilled buckets kept", len(r.ips))
	}
	clear(r.ips)
	fill(now)
	r.allow(netip.AddrFrom4([4]byte{12, 0, 0, 1}), now)
	if len(r.ips) != 1 {
		t.Fatal("full limiter not cleared", len(r.ips))
	}
}

func TestTableEdges(t *testing.T) {
	now := time.Now()
	self := RandomID()
	tb := newTable(self)
	if tb.replied(NodeInfo{ID: self, Addr: peerA}, now) != nil || tb.replied(NodeInfo{Addr: peerA}, now) != nil || tb.len() != 0 {
		t.Fatal("self or zero ID entered")
	}
	if tb.wants(self, now) {
		t.Fatal("wants self")
	}
	tb.accept = func(NodeInfo) bool { return false }
	tb.replied(NodeInfo{ID: idAt(self, 0), Addr: peerA}, now)
	if tb.len() != 0 {
		t.Fatal("refused node entered")
	}
	tb.accept = nil
	id := idAt(self, 0)
	tb.replied(NodeInfo{ID: id, Addr: peerA}, now)
	tb.replied(NodeInfo{ID: id, Addr: peerB}, now)
	if tb.len() != 1 || tb.wants(id, now) {
		t.Fatal("same ID at another address", tb.len())
	}
	// An address that answers with another ID is a new node.
	id = idAt(self, 0)
	tb.replied(NodeInfo{ID: id, Addr: peerA}, now)
	if tb.len() != 1 || tb.get(peerA).ID != id {
		t.Fatal("address with a new ID")
	}

	// Every bucket gives its least recently seen node that is not good.
	if q := tb.questionable(now); len(q) != 0 {
		t.Fatal("good node questionable")
	}
	tb.get(peerA).failures = 1
	if q := tb.questionable(now); len(q) != 1 || !q[0].pinging {
		t.Fatal(q)
	}

	// A split moves the replacements that share more bits with us to the
	// new bucket, and fills it from them.
	tb = newTable(self)
	b := tb.buckets[0]
	for i := range K {
		tb.insert(b, &entry{NodeInfo: NodeInfo{ID: idAt(self, 0), Addr: addr(i)}, replyCount: 1, lastReply: now}, now)
	}
	near := &entry{NodeInfo: NodeInfo{ID: idAt(self, 3), Addr: addr(100)}}
	far := &entry{NodeInfo: NodeInfo{ID: idAt(self, 0), Addr: addr(101)}}
	b.addReplacement(near)
	b.addReplacement(far)
	tb.split()
	if len(tb.buckets) != 2 || !slices.Contains(tb.buckets[0].replacements, far) || tb.get(near.Addr) != near {
		t.Fatal("split")
	}

	// Replacements whose address or IP is in the table are skipped.
	tb = newTable(self)
	b = tb.buckets[0]
	tb.insert(b, &entry{NodeInfo: NodeInfo{ID: idAt(self, 0), Addr: peerA}}, now)
	good := &entry{NodeInfo: NodeInfo{ID: idAt(self, 0), Addr: peerC}}
	b.replacements = []*entry{
		good,
		{NodeInfo: NodeInfo{ID: idAt(self, 0), Addr: netip.AddrPortFrom(peerA.Addr(), 1)}},
		{NodeInfo: NodeInfo{ID: idAt(self, 0), Addr: peerA}},
	}
	if r := b.popReplacement(tb); r != good {
		t.Fatal(r)
	}
}

func TestNewErrors(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("no Send")
	}
	send := func(netip.AddrPort, []byte) {}
	if _, err := New(Config{Send: send, IPv6: true, PublicIP: peerA.Addr()}); err == nil {
		t.Fatal("PublicIP of the other family")
	}
	n, err := New(Config{Send: send})
	if err != nil {
		t.Fatal(err)
	}
	_ = n.Close()
	_ = n.Close()
	if len(n.hosts) != len(DefaultRouters) {
		t.Fatal(n.hosts)
	}
}

func TestAddTorrentNodes(t *testing.T) {
	n := newRawNode(t, Config{})
	nodes := []metainfo.Node{{Host: "11.0.0.9", Port: 6881}, {Host: "x", Port: 0}, {Host: "x", Port: 70000}}
	for i := range 70 {
		nodes = append(nodes, metainfo.Node{Host: "host" + strconv.Itoa(i) + ".example", Port: 6881})
	}
	n.AddTorrentNodes(nodes)
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.seeds) != 1 || len(n.hosts) != 64 {
		t.Fatal(n.seeds, len(n.hosts))
	}
}

func TestHandleDatagramEdges(t *testing.T) {
	n := newRawNode(t, Config{})
	if n.HandleDatagram(peerA, nil) || n.HandleDatagram(peerA, []byte("x")) {
		t.Fatal("non-DHT datagram claimed")
	}
	if !n.HandleDatagram(peerA, []byte("de")) {
		t.Fatal("malformed DHT datagram not claimed")
	}
	// A response nobody waits for is dropped.
	id := remoteID(peerA)
	n.HandleDatagram(peerA, (&msg{T: "zz", Y: "r", R: &ret{ID: id[:]}}).encode())
	// expire of a transaction that is gone does nothing.
	n.expire(&txn{key: txnKey{addr: peerA, t: "zz"}})
	if len(n.out) != 0 {
		t.Fatal("sent something")
	}
}

func TestHandleQueryErrors(t *testing.T) {
	n := newRawNode(t, Config{})
	if m := n.ask(peerA, "ping", &args{ID: []byte("short")}); errCode(m) != ErrCodeProtocol {
		t.Fatal(m)
	}
	self := n.ID()
	if m := n.ask(peerA, "ping", &args{ID: self[:]}); m != nil {
		t.Fatal("answered our own ID")
	}
	for _, q := range []string{"find_node", "get"} {
		if m := n.ask(peerA, q, &args{Target: []byte("abc")}); errCode(m) != ErrCodeProtocol {
			t.Fatal(q, m)
		}
	}
	if m := n.ask(peerA, "announce_peer", &args{InfoHash: []byte("abc")}); errCode(m) != ErrCodeProtocol {
		t.Fatal(m)
	}
	ih := RandomID()
	if m := n.ask(peerA, "announce_peer", &args{InfoHash: ih[:], Token: n.token(peerA)}); errCode(m) != ErrCodeProtocol || m.E.Msg != "invalid port" {
		t.Fatal(m)
	}
	// Unknown queries with a target are answered as find_node.
	target := RandomID()
	if m := n.ask(peerA, "vote", &args{Target: target[:]}); m == nil || m.Y != "r" {
		t.Fatal(m)
	}
	if m := n.ask(peerA, "vote", &args{InfoHash: target[:]}); m == nil || m.Y != "r" {
		t.Fatal(m)
	}
	if m := n.ask(peerA, "vote", &args{}); errCode(m) != ErrCodeMethodUnknown {
		t.Fatal(m)
	}
}

func TestHandleQueryAnnounceAndPeers(t *testing.T) {
	var announced atomic.Int32
	n := newRawNode(t, Config{
		Filter:     func(a netip.AddrPort) bool { return a != peerC },
		OnAnnounce: func(metainfo.InfoHash, netip.AddrPort) { announced.Add(1) },
	})
	ih := RandomID()
	port := int64(7000)
	if m := n.ask(peerA, "announce_peer", &args{InfoHash: ih[:], Token: n.token(peerA), Port: &port}); m == nil || m.Y != "r" {
		t.Fatal(m)
	}
	if announced.Load() != 1 {
		t.Fatal("OnAnnounce not called")
	}
	// The filter keeps a refused peer out of the values.
	n.mu.Lock()
	n.peers.add(ih, peerC, time.Now())
	n.mu.Unlock()
	m := n.ask(peerB, "get_peers", &args{InfoHash: ih[:]})
	if m == nil || len(m.R.Values) != 1 {
		t.Fatal(m)
	}

	// The filter keeps a refused node out of the nodes; a query wanting
	// only IPv6 nodes of an IPv4 node gets none.
	now := time.Now()
	n.mu.Lock()
	n.table.replied(NodeInfo{ID: remoteID(peerA), Addr: peerA}, now)
	n.table.replied(NodeInfo{ID: remoteID(peerC), Addr: peerC}, now)
	n.mu.Unlock()
	target := RandomID()
	m = n.ask(peerB, "find_node", &args{Target: target[:]})
	if nodes, _ := parseCompactNodes(m.R.Nodes, false); len(nodes) != 1 || nodes[0].Addr != peerA {
		t.Fatal(nodes)
	}
	m = n.ask(peerB, "find_node", &args{Target: target[:], Want: []string{"n6"}})
	if len(m.R.Nodes) != 0 || len(m.R.Nodes6) != 0 {
		t.Fatal(m.R)
	}
}

func TestHandleQueryItems(t *testing.T) {
	n := newRawNode(t, Config{})
	_, key, _ := ed25519.GenerateKey(nil)
	it, _ := NewMutableItem("v", nil, 2, key)
	n.mu.Lock()
	_ = n.items.put(it, nil, time.Now())
	n.mu.Unlock()
	target := it.Target()
	seq := int64(2)
	m := n.ask(peerA, "get", &args{Target: target[:], Seq: &seq})
	if m == nil || m.R.Seq == nil || *m.R.Seq != 2 || len(m.R.V) != 0 {
		t.Fatal("an asker with the item got it again", m)
	}

	tok := n.token(peerA)
	one, three := int64(1), int64(3)
	sig := bytes.Repeat([]byte{1}, 64)
	k := bytes.Repeat([]byte{2}, 32)
	newer, _ := NewMutableItem("v3", nil, 3, key)
	for _, c := range []struct {
		a    *args
		code int
	}{
		{&args{Token: tok, V: bencodeString(MaxItemValue + 10)}, ErrCodeTooBig},
		{&args{Token: tok, V: bencode.RawMessage("i1e"), K: []byte("short"), Sig: sig, Seq: &one}, ErrCodeProtocol},
		{&args{Token: tok, V: bencode.RawMessage("i1e"), K: k, Sig: sig, Seq: &one}, ErrCodeBadSignature},
		{&args{Token: tok}, ErrCodeProtocol},
		{&args{Token: tok, V: newer.V, K: newer.K[:], Sig: newer.Sig[:], Seq: &three, Cas: &one}, ErrCodeCASMismatch},
	} {
		if m := n.ask(peerA, "put", c.a); errCode(m) != c.code {
			t.Fatal(c.code, m)
		}
	}
}

// isCASMismatch reports whether err is BEP 44's error 301, the answer to a
// put whose cas is not the sequence number the node holds.
func isCASMismatch(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == ErrCodeCASMismatch
}

// Two writers of one key read the same item. The second writer's put
// carries the sequence number it read, so the node, which already has the
// first writer's newer item, refuses it with error 301.
func TestPutSendsCas(t *testing.T) {
	_, key, _ := ed25519.GenerateKey(nil)
	salt := []byte("cas")
	first, _ := NewMutableItem("first", salt, 1, key)
	other, _ := NewMutableItem("other", salt, 2, key) // the other writer's put
	stale, _ := NewMutableItem("stale", salt, 2, key) // ours, from a get of seq 1
	cas := first.Seq
	stale.Cas = &cas

	var mu sync.Mutex
	held := first // what the storage node holds
	var puts []*args
	n := newFakeNode(t, Config{}, func(to netip.AddrPort, q *msg) *msg {
		id := remoteID(to)
		r := &msg{R: &ret{ID: id[:], Token: []byte("tok")}}
		mu.Lock()
		defer mu.Unlock()
		switch q.Q {
		case "get":
			// The node answers with what it holds; the other writer's put
			// lands before ours does.
			k, sig, seq, v := held.K, held.Sig, held.Seq, held.V
			r.R.K, r.R.Sig, r.R.Seq, r.R.V = k[:], sig[:], &seq, v
			held = other
		case "put":
			puts = append(puts, q.A)
			if len(q.A.K) == 0 {
				break // an immutable put, under a target this node lacks
			}
			var e *Error
			switch {
			case q.A.Cas != nil && *q.A.Cas != held.Seq:
				e = ErrItemCASMismatch
			case *q.A.Seq < held.Seq || *q.A.Seq == held.Seq && !bytes.Equal(q.A.V, held.V):
				e = ErrItemSeqTooLow
			}
			if e != nil {
				return &msg{Y: "e", E: e}
			}
		}
		return r
	})
	n.AddNodes(NodeInfo{Addr: peerA})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if got, err := n.Put(ctx, stale); got != 0 || !isCASMismatch(err) {
		t.Fatalf("stale put: %d, %v", got, err)
	}
	mu.Lock()
	if len(puts) != 1 || puts[0].Cas == nil || *puts[0].Cas != cas {
		t.Fatalf("stale put sent %+v", puts)
	}
	mu.Unlock()

	// An immutable item carries no cas, and its put goes through.
	im, _ := NewImmutableItem("immutable")
	if got, err := n.Put(ctx, im); got != 1 || err != nil {
		t.Fatalf("immutable put: %d, %v", got, err)
	}
	mu.Lock()
	last := puts[len(puts)-1]
	mu.Unlock()
	if last.Cas != nil || len(last.K) != 0 {
		t.Fatalf("immutable put sent cas %v, k %x", last.Cas, last.K)
	}
}

func TestNodeQueriesErrors(t *testing.T) {
	noSamples, oddSamples := peerA, peerB
	n := newFakeNode(t, Config{}, func(to netip.AddrPort, q *msg) *msg {
		id := remoteID(to)
		r := &msg{R: &ret{ID: id[:]}}
		switch {
		case q.Q == "ping" && to == noSamples:
			// An "ip" of the other family is no vote. Only the pinged
			// peer answers, so peerC, the silent one the canceled call
			// goes to, does not race that call with an answer.
			r.IP = appendCompactAddr(nil, peer6)
		case to == oddSamples:
			b := []byte("1234567")
			r.R.Samples = &b
		case to == noSamples:
		default:
			return nil
		}
		return r
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if id, err := n.Ping(ctx, peerA); err != nil || id != remoteID(peerA) {
		t.Fatal(id, err)
	}
	if n.ExternalIP().IsValid() {
		t.Fatal("voted for an address of the other family")
	}
	if _, err := n.Ping(ctx, peer6); err == nil {
		t.Fatal("pinged an address of the other family")
	}
	target := RandomID()
	if _, err := n.SampleInfohashes(ctx, peer6, target); err == nil {
		t.Fatal("sampled an address of the other family")
	}
	if _, err := n.SampleInfohashes(ctx, noSamples, target); err == nil {
		t.Fatal("no samples accepted")
	}
	if _, err := n.SampleInfohashes(ctx, oddSamples, target); err != errMalformed {
		t.Fatal(err)
	}
	done, cancelDone := context.WithCancel(context.Background())
	cancelDone()
	if _, err := n.Ping(done, peerC); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// A call whose context is done before it starts returns the context's error
// and sends nothing, even when the peer would answer at once. Were it sent,
// the answer could be in the call before it waits, and the select would
// pick between the answer and the context and could return either.
func TestCallWithDoneContext(t *testing.T) {
	var n *Node
	var sent atomic.Int32
	cfg := Config{
		Routers: []string{},
		// Send answers on the sending goroutine, so the answer is in the
		// call before it waits, as an answer that arrives at once is.
		Send: func(to netip.AddrPort, b []byte) {
			sent.Add(1)
			q, err := parseMsg(b)
			if err != nil || q.Y != "q" || n == nil {
				return
			}
			id := remoteID(to)
			n.HandleDatagram(to, (&msg{T: q.T, Y: "r", R: &ret{ID: id[:]}}).encode())
		},
	}
	var err error
	n, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 100; i++ {
		if _, err := n.Ping(ctx, peerA); !errors.Is(err, context.Canceled) {
			t.Fatalf("call %d with a done context: %v", i, err)
		}
	}
	if got := sent.Load(); got != 0 {
		t.Fatalf("%d queries sent with a done context", got)
	}
	// The peer answers at once for a call that does wait, so the check
	// above is not passing for want of an answer.
	if id, err := n.Ping(context.Background(), peerA); err != nil || id != remoteID(peerA) {
		t.Fatalf("live call: %v, %v", id, err)
	}
	if got := sent.Load(); got != 1 {
		t.Fatalf("%d queries sent for the live call, want 1", got)
	}
}

func TestLookupsWithoutNodes(t *testing.T) {
	n := newFakeNode(t, Config{}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ih := metainfo.InfoHash(RandomID())
	if _, err := n.FindNode(ctx, RandomID()); err != ErrNoNodes {
		t.Fatal(err)
	}
	if _, err := n.Announce(ctx, ih, 0, false, nil); err == nil {
		t.Fatal("announced port 0")
	}
	if _, err := n.Announce(ctx, ih, 1, false, nil); err != ErrNoNodes {
		t.Fatal(err)
	}
	if _, err := n.Get(ctx, RandomID()); err != ErrNoNodes {
		t.Fatal(err)
	}
	if _, err := n.GetMutable(ctx, [32]byte{1}, nil); err != ErrNoNodes {
		t.Fatal(err)
	}
	if _, err := n.Put(ctx, &Item{}); err == nil {
		t.Fatal("put an invalid item")
	}
	it, _ := NewImmutableItem(1)
	if _, err := n.Put(ctx, it); err != ErrNoNodes {
		t.Fatal(err)
	}

	// A lookup whose context is done while it waits returns its error, as
	// does a Bootstrap.
	n.AddNodes(NodeInfo{Addr: peerA})
	done, cancelDone := context.WithCancel(context.Background())
	cancelDone()
	if _, err := n.FindNode(done, RandomID()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := n.Bootstrap(done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestLookupsWithoutTokensOrItems(t *testing.T) {
	big := bencodeString(MaxItemValue + 10)
	bigTarget := ID(sha1.Sum(big))
	n := newFakeNode(t, Config{}, func(to netip.AddrPort, q *msg) *msg {
		id := remoteID(to)
		r := &msg{R: &ret{ID: id[:]}}
		if q.Q == "get" {
			switch ID(q.A.Target) {
			case bigTarget:
				r.R.V = big
			default:
				r.R.V = bencode.RawMessage("i1e")
				k := bytes.Repeat([]byte{3}, 32)
				seq := int64(1)
				r.R.K, r.R.Sig, r.R.Seq = k, make([]byte, 64), &seq
			}
		}
		return r
	})
	n.AddNodes(NodeInfo{Addr: peerA})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := n.Announce(ctx, metainfo.InfoHash(RandomID()), 1, false, nil); err != ErrNoNodes {
		t.Fatal(err)
	}
	it, _ := NewImmutableItem(1)
	if _, err := n.Put(ctx, it); err != ErrNoNodes {
		t.Fatal(err)
	}
	// Values that are not the item looked up are passed over.
	if _, err := n.Get(ctx, RandomID()); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err := n.Get(ctx, bigTarget); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err := n.GetMutable(ctx, [32]byte{1}, nil); err != ErrNotFound {
		t.Fatal(err)
	}
}

// Announce returns when its context is done while it waits for the
// announcements to be answered.
func TestAnnounceContextDone(t *testing.T) {
	n := newFakeNode(t, Config{QueryTimeout: 30 * time.Second, QueryRetries: -1}, func(to netip.AddrPort, q *msg) *msg {
		if q.Q != "get_peers" {
			return nil
		}
		id := remoteID(to)
		return &msg{R: &ret{ID: id[:], Token: []byte("tok")}}
	})
	n.AddNodes(NodeInfo{Addr: peerA})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := n.Announce(ctx, metainfo.InfoHash(RandomID()), 1, false, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestLookupInternals(t *testing.T) {
	n := newRawNode(t, Config{})
	target := RandomID()
	l := n.findNodeLookup(target)
	// The candidates are bounded, the closest kept.
	for i := range 4 * maxCandidates {
		l.add(NodeInfo{ID: RandomID(), Addr: netip.AddrPortFrom(netip.AddrFrom4([4]byte{11, 2, byte(i >> 8), byte(i)}), 1)})
	}
	if len(l.cands) != maxCandidates {
		t.Fatal(len(l.cands))
	}
	far := target
	far[0] ^= 0x80
	l.add(NodeInfo{ID: far, Addr: peerA})
	if slices.ContainsFunc(l.cands, func(c *cand) bool { return c.ID == far }) {
		t.Fatal("a farther node entered a full candidate list")
	}

	// An event of a node no longer in flight is ignored; an answer with our
	// own ID fails the node; an answer with another ID than the one we
	// knew moves the node.
	l.handle(lookupEvent{c: &cand{state: candReplied}})
	self := n.ID()
	c := &cand{state: candInflight}
	l.inflight, l.active = 1, 1
	l.handle(lookupEvent{c: c, m: &msg{R: &ret{ID: self[:]}}})
	if c.state != candFailed {
		t.Fatal(c.state)
	}
	c = l.cands[0]
	c.state = candInflight
	l.inflight, l.active = 1, 1
	newID := remoteID(peerB)
	l.handle(lookupEvent{c: c, m: &msg{R: &ret{ID: newID[:]}}})
	if c.ID != newID || c.state != candReplied || !slices.Contains(l.cands, c) {
		t.Fatal(c)
	}
}

func TestMaintain(t *testing.T) {
	n := newFakeNode(t, Config{QueryTimeout: 500 * time.Millisecond}, func(to netip.AddrPort, _ *msg) *msg {
		id := remoteID(to)
		return &msg{R: &ret{ID: id[:]}}
	})
	now := time.Now()
	n.mu.Lock()
	for _, a := range []netip.AddrPort{peerA, peerB} {
		n.table.replied(NodeInfo{ID: remoteID(a), Addr: a}, now)
	}
	n.table.get(peerA).failures = 1
	for _, b := range n.table.buckets {
		b.changed = now.Add(-time.Hour)
	}
	n.seeds = append(n.seeds, peerC)
	n.mu.Unlock()
	n.maintain()

	deadline := time.Now().Add(10 * time.Second)
	for {
		n.mu.Lock()
		idle := !n.refreshing && !n.bootstrapping && !n.lastBootstrap.IsZero()
		expired := !n.lastExpire.IsZero()
		pinged := n.table.get(peerA) == nil || n.table.get(peerA).failures == 0
		n.mu.Unlock()
		if idle && expired && pinged {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("maintenance did not finish", idle, expired, pinged)
		}
		time.Sleep(5 * time.Millisecond)
	}
	_ = n.Close()
	n.maintain()
}

// A node bootstraps from a router, which stays out of its routing table,
// and its lookups start from the router while the table is short of nodes.
func TestBootstrapFromRouter(t *testing.T) {
	router := netip.MustParseAddrPort("11.0.0.5:6881")
	var routerQueries atomic.Int32
	n := newFakeNode(t, Config{Routers: []string{router.String()}}, func(to netip.AddrPort, _ *msg) *msg {
		id := remoteID(to)
		r := &msg{R: &ret{ID: id[:]}}
		if to == router {
			routerQueries.Add(1)
			r.R.Nodes = appendCompactNodes(nil, []NodeInfo{{ID: remoteID(peerA), Addr: peerA}}, false)
		}
		return r
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.Bootstrap(ctx); err != nil {
		t.Fatal(err)
	}
	nodes := n.Nodes()
	if len(nodes) != 1 || nodes[0].Addr != peerA {
		t.Fatal(nodes)
	}
	before := routerQueries.Load()
	if _, err := n.FindNode(ctx, RandomID()); err != nil {
		t.Fatal(err)
	}
	if routerQueries.Load() == before {
		t.Fatal("the lookup did not ask the router")
	}
}

// A bootstrap whose seed query, or whose seed's answer, is lost asks the
// seed again: with nothing in the table there is no node to route around
// the one that stayed silent.
func TestBootstrapRetriesLostSeed(t *testing.T) {
	seed := peerA
	var queries atomic.Int32
	n := newFakeNode(t, Config{QueryTimeout: 200 * time.Millisecond}, func(to netip.AddrPort, _ *msg) *msg {
		if to != seed {
			return nil
		}
		if queries.Add(1) == 1 {
			return nil // the network loses the first exchange
		}
		id := remoteID(to)
		return &msg{R: &ret{ID: id[:]}}
	})
	n.AddNodes(NodeInfo{Addr: seed})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.Bootstrap(ctx); err != nil {
		t.Fatalf("bootstrap after a lost seed query: %v", err)
	}
	if nodes := n.Nodes(); len(nodes) != 1 || nodes[0].Addr != seed {
		t.Fatalf("nodes %v after a lost seed query", nodes)
	}
	if got := queries.Load(); got < 2 {
		t.Fatalf("the seed was asked %d time(s), want the lost one retried", got)
	}
}

func TestResolve(t *testing.T) {
	n := newRawNode(t, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got := n.resolve(ctx, []string{"nohost", "11.0.0.1:0", "11.0.0.1:x", "11.0.0.1:1", "[2001:db8::1]:1", ":1", "localhost:1"})
	if !slices.Contains(got, netip.MustParseAddrPort("11.0.0.1:1")) || slices.Contains(got, peer6) {
		t.Fatal(got)
	}
	t.Log("resolved", got)
}

func TestListenErrors(t *testing.T) {
	e := startEngine(t)
	if _, err := Listen(e, "127.0.0.1:0", Config{IPv6: true, PublicIP: peerA.Addr()}); err == nil {
		t.Fatal("Listen with a bad Config")
	}
	if _, err := Listen(e, "no address", Config{Routers: []string{}}); err == nil {
		t.Fatal("Listen at a bad address")
	}
}

func TestTransport(t *testing.T) {
	e := startEngine(t)
	tr := &transport{engine: e, conns: map[netip.AddrPort]*fib.Connection{}, opening: map[netip.AddrPort][][]byte{}}
	n, err := New(Config{Send: tr.send, Routers: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	tr.node = n
	i, err := e.AddBinding(fib.Binding{Network: "udp4", Addr: "127.0.0.1:0", Handler: transportHandler{tr}})
	if err != nil {
		t.Fatal(err)
	}
	tr.binding = i
	defer func() { _ = e.RemoveBinding(i) }()
	to := netip.MustParseAddrPort("127.0.0.1:9")

	// Datagrams to an address being opened wait, up to a bound.
	tr.opening[to] = nil
	for range 10 {
		tr.send(to, []byte("x"))
	}
	if len(tr.opening[to]) != 8 {
		t.Fatal(len(tr.opening[to]))
	}
	// Past maxOpening, datagrams to new addresses are dropped.
	for j := range maxOpening {
		tr.opening[netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 1, byte(j)}), uint16(j+1))] = nil
	}
	other := netip.MustParseAddrPort("127.0.0.2:9")
	tr.send(other, []byte("x"))
	if _, ok := tr.opening[other]; ok {
		t.Fatal("opened past maxOpening")
	}
	clear(tr.opening)

	// open keeps a connection a datagram opened meanwhile.
	c, err := e.OpenUDPPeer(i, to)
	if err != nil {
		t.Fatal(err)
	}
	tr.mu.Lock()
	tr.conns[to] = c
	tr.opening[to] = [][]byte{[]byte("x")}
	tr.mu.Unlock()
	tr.open(to)
	tr.mu.Lock()
	kept := tr.conns[to] == c && len(tr.opening) == 0
	tr.mu.Unlock()
	if !kept {
		t.Fatal("open replaced the connection")
	}
	// open of a binding that is not there gives up.
	bad := &transport{engine: e, binding: -1, conns: map[netip.AddrPort]*fib.Connection{}, opening: map[netip.AddrPort][][]byte{to: nil}}
	bad.open(to)
	if len(bad.conns) != 0 || len(bad.opening) != 0 {
		t.Fatal("open of no binding")
	}

	// The handler hands datagrams to the node.
	h := transportHandler{tr}
	h.OnOpen(c)
	h.OnPriorityData(c, nil)
	b := bufferpool.Get(1)
	b[0] = 'x'
	h.OnData(c, b)

	// A send on a closed connection opens a new one.
	_ = c.Close()
	deadline := time.Now().Add(10 * time.Second)
	for c.Send([]byte("x")) == nil {
		if time.Now().After(deadline) {
			t.Fatal("connection not closed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := c.Send([]byte("x")); errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.EPIPE) {
		// fib's loop drops the closed connection a moment after Close:
		// until then OpenUDPPeer still returns it, and open would keep it.
		for {
			nc, err := e.OpenUDPPeer(i, to)
			if err == nil && nc != c {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("fib still hands out the closed connection: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		tr.mu.Lock()
		tr.conns[to] = c
		tr.mu.Unlock()
		tr.send(to, []byte("x"))
		for {
			tr.mu.Lock()
			nc := tr.conns[to]
			tr.mu.Unlock()
			if nc != nil && nc != c {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("no new connection")
			}
			time.Sleep(5 * time.Millisecond)
		}
	} else {
		t.Log("send on a closed connection:", err)
	}

	// Nothing is sent once the transport is closed.
	tr.close()
	tr.send(other, []byte("x"))
	if len(tr.opening) != 0 {
		t.Fatal("sent after close")
	}
}

// The queries' transaction IDs are random, not a counter's next values an
// off-path forger could guess, and unique among those waiting for the
// same address.
func TestQueryTransactionIDsRandom(t *testing.T) {
	n := newRawNode(t, Config{})
	const queries = 64
	for range queries {
		n.query(peerA, "ping", &args{}, queryOpts{}, nil)
	}
	seen := map[string]bool{}
	sequential := 0
	var last []byte
	for range queries {
		var b []byte
		select {
		case b = <-n.out:
		case <-time.After(5 * time.Second):
			t.Fatal("a query was not sent")
		}
		m, err := parseMsg(b)
		if err != nil {
			t.Fatal(err)
		}
		tid := []byte(m.T)
		if len(tid) != tidLen {
			t.Fatalf("transaction ID %x: %d bytes, want %d", tid, len(tid), tidLen)
		}
		if seen[m.T] {
			t.Fatalf("transaction ID %x twice", tid)
		}
		seen[m.T] = true
		if last != nil && bytes.Equal(tid[:len(tid)-1], last[:len(last)-1]) && tid[len(tid)-1] == last[len(last)-1]+1 {
			sequential++
		}
		last = tid
	}
	if sequential > 2 {
		t.Fatalf("%d of %d transaction IDs followed the one before", sequential, queries-1)
	}
	if got := n.Stats().Transactions; got != queries {
		t.Fatalf("%d transactions waiting, want %d", got, queries)
	}
}
