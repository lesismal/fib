package bittorrent

import (
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bittorrent/peer"
)

// wireTorrent makes a single-file v1 torrent of n pieces of 16 KiB.
func wireTorrent(t *testing.T, n int) (string, *metainfo.MetaInfo) {
	t.Helper()
	sdir := t.TempDir()
	testFiles(t, sdir, "content", n*16<<10)
	return sdir, buildTorrent(t, sdir, "content", metainfo.V1, 16<<10)
}

func waitTorrentState(t *testing.T, tor *Torrent, s State) {
	t.Helper()
	waitFor(t, "state "+s.String(), func() bool { return tor.State() == s })
}

func waitPeerClosed(t *testing.T, tor *Torrent, pc *peerConn) {
	t.Helper()
	waitFor(t, "peer closed", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return pc.closed
	})
}

func TestWireLeecher(t *testing.T) {
	_, mi := wireTorrent(t, 4)
	ih := [20]byte(mi.Info.InfoHashV1())
	// A queue bound below a piece: no piece buffers, each block written
	// as it comes and the piece checked from storage.
	lc := newTestClient(t, t.TempDir(), memStorage, func(c *Config) { c.DiskQueueBytes = 1 })
	tor, err := lc.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitTorrentState(t, tor, StateDownloading)

	// A have of a piece out of range, a bitfield of the wrong length:
	// protocol errors.
	r := dialRaw(t, lc, ih)
	r.send(&peer.Message{Type: peer.MsgHave, Index: 99})
	r.waitClosed()
	r = dialRaw(t, lc, ih)
	r.send(&peer.Message{Type: peer.MsgBitfield, Data: []byte{0xf0, 0, 0}})
	r.waitClosed()

	// Without the Fast extension a choke drops the requests.
	r = dialRaw(t, lc, ih, noFast)
	pc := peerOf(t, tor, r)
	r.send(&peer.Message{Type: peer.MsgBitfield, Data: []byte{0xf0}})
	r.expect("interested", isType(peer.MsgInterested))
	r.send(&peer.Message{Type: peer.MsgUnchoke})
	r.expect("request", isType(peer.MsgRequest))
	r.send(&peer.Message{Type: peer.MsgChoke})
	waitFor(t, "requests dropped", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return len(pc.pending) == 0
	})
	r.send(&peer.Message{Type: peer.MsgPort, Port: 6881})
	r.send(&peer.Message{Type: peer.MsgUnchoke})
	req := r.expect("request", isType(peer.MsgRequest))
	// A block of the wrong length is wasted; then the block, of bad
	// bytes: the piece fails its check, and its only sender is banned.
	r.send(&peer.Message{Type: peer.MsgPiece, Index: req.Index, Begin: req.Begin, Data: make([]byte, 100)})
	r.send(&peer.Message{Type: peer.MsgPiece, Index: req.Index, Begin: req.Begin, Data: make([]byte, req.Length)})
	r.waitClosed()
	waitFor(t, "hash failure", func() bool { return tor.Stats().HashFails > 0 })

	// A peer gone: what reaches it is dropped.
	waitPeerClosed(t, tor, pc)
	tor.OnMessage(pc.c, &peer.Message{Keepalive: true})
	tor.OnMessage(pc.c, &peer.Message{Type: peer.MsgChoke})
	tor.OnMessage(pc.c, &peer.Message{Type: peer.MsgPiece, Data: make([]byte, 10)})
	tor.OnMessage(pc.c, &peer.Message{Type: peer.MsgExtended, ExtendedID: 0})
	tor.OnWritable(pc.c)
}

func TestWireSeeder(t *testing.T) {
	sdir, mi := wireTorrent(t, 20)
	ih := [20]byte(mi.Info.InfoHashV1())
	sc, st := seed(t, sdir, mi, func(c *Config) { c.DisablePEX = true })
	r := dialRaw(t, sc, ih)
	pc := peerOf(t, st, r)
	r.expect("have all", isType(peer.MsgHaveAll))
	fast, slow := -1, -1
	locked(st, func() {
		for i := range 20 {
			if pc.fastSet[uint32(i)] {
				fast = i
			} else {
				slow = i
			}
		}
	})
	if fast < 0 || slow < 0 {
		t.Fatalf("allowed fast %d, not %d", fast, slow)
	}
	blk := func(i int) peer.Request { return peer.Request{Index: uint32(i), Length: 16 << 10} }
	// Choked: a piece not allowed fast is rejected.
	r.send(&peer.Message{Type: peer.MsgRequest, Index: uint32(slow), Length: 16 << 10})
	r.expect("reject", isType(peer.MsgRejectRequest))
	// Choking with requests queued rejects all but the allowed fast.
	locked(st, func() {
		pc.upq = []peer.Request{blk(fast), blk(slow)}
		st.chokeLocked(pc)
		if len(pc.upq) != 1 {
			t.Errorf("queue after choke: %v", pc.upq)
		}
	})
	r.expect("reject of the queued", isType(peer.MsgRejectRequest))
	r.send(&peer.Message{Type: peer.MsgInterested})
	r.expect("unchoke", isType(peer.MsgUnchoke))
	r.send(&peer.Message{Type: peer.MsgInterested}) // unchoked already
	// A request queued already is not queued twice.
	locked(st, func() { pc.upq = []peer.Request{blk(slow)} })
	st.onRequest(pc, blk(slow))
	// A piece no longer had is rejected on its way out.
	locked(st, func() {
		st.pieces[slow].have = false
		pc.upq = []peer.Request{blk(slow)}
	})
	st.pump(pc)
	r.expect("reject of a piece not had", func(m *peer.Message) bool {
		return m.Type == peer.MsgRejectRequest && m.Index == uint32(slow)
	})
	locked(st, func() { st.pieces[slow].have = true })
	st.OnWritable(pc.c)
	// PEX is off: a ut_pex message is ignored, and none is sent.
	pex, err := (&peer.Pex{Added: []peer.PexPeer{{Addr: netip.MustParseAddrPort("10.0.0.1:1")}}}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	r.sendExtHandshake(&peer.ExtendedHandshake{M: map[string]int{peer.ExtPex: rawPexID}})
	r.sendExt(clientPexID, pex)
	st.tick(time.Now(), time.Second)
	// Data gone from storage: the request is rejected.
	if err := os.Truncate(filepath.Join(sdir, "content"), 100); err != nil {
		t.Fatal(err)
	}
	r.send(&peer.Message{Type: peer.MsgRequest, Index: uint32(slow), Length: 16 << 10})
	r.expect("reject of data gone", isType(peer.MsgRejectRequest))

	// Without the Fast extension a choke drops the queue.
	r2 := dialRaw(t, sc, ih, noFast)
	pc2 := peerOf(t, st, r2)
	r2.expect("bitfield", isType(peer.MsgBitfield))
	locked(st, func() {
		pc2.upq = []peer.Request{blk(slow)}
		st.chokeLocked(pc2)
		// What its close is to undo: the optimistic unchoke, a hash
		// request, a candidate it lasted a while as.
		st.optimistic = pc2
		st.hashReqs[hashKey{index: 1}] = hashReq{pc: pc2}
		pc2.listen = netip.MustParseAddrPort("127.0.0.1:1")
		st.pool[pc2.listen] = &candidate{addr: pc2.listen, connected: true, conn: pc2}
		pc2.since = time.Now().Add(-2 * time.Minute)
	})
	r2.conn.Close()
	waitPeerClosed(t, st, pc2)
	locked(st, func() {
		if st.optimistic != nil || len(st.hashReqs) != 0 || st.pool[pc2.listen].fails != 0 {
			t.Error("close left state behind")
		}
	})
}

func TestWireHandshakeRefused(t *testing.T) {
	_, mi := wireTorrent(t, 2)
	ih := [20]byte(mi.Info.InfoHashV1())
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, err := c.AddTorrent(mi, &AddOptions{Paused: true, Limits: TorrentLimits{MaxConns: 1}})
	if err != nil {
		t.Fatal(err)
	}
	// Paused.
	dialRaw(t, c, ih).waitClosed()
	tor.Start()
	waitTorrentState(t, tor, StateDownloading)
	// Itself.
	dialRaw(t, c, ih, func(h *peer.Handshake) { h.PeerID = c.peerID }).waitClosed()
	// Over the torrent's connection limit.
	r := dialRaw(t, c, ih)
	peerOf(t, tor, r)
	dialRaw(t, c, ih).waitClosed()
	// Banned: every peer at the address.
	r.conn.Close()
	c.Ban(netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), 0))
	dialRaw(t, c, ih).waitClosed()
	if banKey(netip.MustParseAddrPort("127.0.0.1:5"), netip.AddrPort{}).Port() != 5 {
		t.Fatal("banKey of a loopback peer without a listen address")
	}
}

// TestWireUpkeep drives the ticks of a downloading torrent: snubbing,
// the rechoke's order, closed dials forgotten.
func TestWireUpkeep(t *testing.T) {
	_, mi := wireTorrent(t, 4)
	ih := [20]byte(mi.Info.InfoHashV1())
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, err := c.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitTorrentState(t, tor, StateDownloading)
	var rs []*rawPeer
	var pcs []*peerConn
	for range 3 {
		r := dialRaw(t, c, ih, noFast)
		rs = append(rs, r)
		pcs = append(pcs, peerOf(t, tor, r))
	}
	// Choked by a peer without the Fast extension: a have asks for
	// nothing.
	rs[0].send(&peer.Message{Type: peer.MsgHave, Index: 0})
	rs[0].expect("interested", isType(peer.MsgInterested))
	rs[0].send(&peer.Message{Type: peer.MsgUnchoke})
	rs[0].expect("request", isType(peer.MsgRequest))
	for _, r := range rs {
		r.send(&peer.Message{Type: peer.MsgInterested})
	}
	waitFor(t, "peers interested", func() bool {
		for _, pc := range pcs {
			if !pc.c.PeerInterested() {
				return false
			}
		}
		return true
	})
	locked(tor, func() {
		pcs[0].snubbed = true
		pcs[1].down.perSec, pcs[2].down.perSec = 5, 5
		pcs[1].up.perSec, pcs[2].up.perSec = 1, 2
		tor.rechokeLocked(time.Now())
		pcs[1].down.perSec = 9
		tor.rechokeLocked(time.Now())
		tor.early[pcs[2].c] = earlyClose{at: time.Now().Add(-time.Hour)}
		pcs[1].snubbed = true
	})
	// A minute on, the peer that sent nothing for its requests is
	// snubbed.
	tor.tick(time.Now().Add(2*time.Minute), time.Second)
	locked(tor, func() {
		if len(tor.early) != 0 {
			t.Error("early close kept")
		}
		if !pcs[0].snubbed {
			t.Error("not snubbed")
		}
	})
	// A snubbed peer gets one request at a time.
	rs[0].expect("request", isType(peer.MsgRequest))
	tor.Pause()
	tor.tick(time.Now(), time.Second)
}
