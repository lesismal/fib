package bittorrent

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bittorrent/peer"
)

func v2Peer(h *peer.Handshake) { h.Reserved.SetV2(true) }

// v2Torrent makes a v2 torrent of a file of four pieces and a small one,
// and returns it with its piece layers and without.
func v2Torrent(t *testing.T) (dir string, mi, bare *metainfo.MetaInfo, files map[string][]byte) {
	t.Helper()
	dir = t.TempDir()
	files = testFiles(t, dir, "content", 64<<10, 1000)
	mi = buildTorrent(t, dir, "content", metainfo.V2, 16<<10)
	b := *mi
	b.PieceLayers = nil
	return dir, mi, &b, files
}

// blockDisk occupies the client's one disk worker until the returned
// func is called.
func blockDisk(c *Client) func() {
	ch := make(chan struct{})
	started := make(chan struct{})
	c.disk.run(func() { close(started); <-ch })
	<-started
	return func() { close(ch) }
}

// TestWireHashes fetches a v2 torrent's piece layer from peers (BEP 52),
// through what they may get wrong.
func TestWireHashes(t *testing.T) {
	sdir, mi, bare, files := v2Torrent(t)
	ih := [20]byte(mi.Info.InfoHashV2().Truncate())
	var root [32]byte
	big := -1
	for i, f := range mi.Info.FileList() {
		if f.Length == 64<<10 {
			root, big = f.PiecesRoot, i
		}
	}
	layer := mi.PieceLayers[root]
	if big < 0 || len(layer) != 4*32 {
		t.Fatal("no layer of the large file")
	}
	// The data in place: the check finds the pieces, which wait for
	// their layer.
	c := newTestClient(t, sdir, func(c *Config) { c.DiskWorkers = 1 })
	tor, err := c.AddTorrent(bare, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "pieces waiting for hashes", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return !tor.checking && len(tor.partials) > 0
	})
	// No v2 peer to ask.
	locked(tor, tor.requestHashesLocked)

	a := dialRaw(t, c, ih, v2Peer)
	pa := peerOf(t, tor, a)
	req := a.expect("hash request", isType(peer.MsgHashRequest))
	if req.PiecesRoot != root || req.Length != 4 {
		t.Fatalf("hash request %+v", req)
	}
	b := dialRaw(t, c, ih, v2Peer)
	pb := peerOf(t, tor, b)
	locked(tor, func() {
		if tor.hashPeerLocked(pa) != pb {
			t.Error("hashPeer not the other")
		}
	})
	hashes := func(index, length uint32, data []byte) *peer.Message {
		return &peer.Message{Type: peer.MsgHashes, PiecesRoot: root, BaseLayer: req.BaseLayer, Index: index, Length: length, Data: data}
	}
	// The peer asked, and its request.
	asked := func() *rawPeer {
		t.Helper()
		var r *rawPeer
		locked(tor, func() {
			for _, q := range tor.hashReqs {
				r = a
				if q.pc == pb {
					r = b
				}
			}
		})
		if r == nil {
			t.Fatal("no hash request outstanding")
		}
		r.expect("hash request", isType(peer.MsgHashRequest))
		return r
	}
	// Hashes not asked for; then the reject of the request: b is asked.
	a.send(hashes(512, 4, layer))
	a.send(&peer.Message{Type: peer.MsgHashReject, PiecesRoot: root, BaseLayer: req.BaseLayer, Index: 0, Length: 4})
	b.expect("hash request", isType(peer.MsgHashRequest))
	// Fewer hashes than said: dropped, and asked again.
	b.send(hashes(0, 4, layer[:64]))
	noRequests := func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return len(tor.hashReqs) == 0
	}
	waitFor(t, "request dropped", noRequests)
	locked(tor, tor.requestHashesLocked)
	r := asked()
	// Wrong hashes: asked again.
	wrong := append([]byte(nil), layer...)
	wrong[0] ^= 0xff
	r.send(hashes(0, 4, wrong))
	waitFor(t, "wrong hashes dropped", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		lf := tor.layerParts[root]
		return lf != nil && !lf.checking && !lf.got[0] && len(tor.hashReqs) == 0
	})
	// Hashes the layer's fetch was dropped under, while their check was
	// queued.
	locked(tor, tor.requestHashesLocked)
	r = asked()
	unblock := blockDisk(c)
	r.send(hashes(0, 4, layer))
	waitFor(t, "layer checking", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		lf := tor.layerParts[root]
		return lf != nil && lf.checking
	})
	locked(tor, func() {
		lf := tor.layerParts[root]
		// Hashes for a layer being checked already: nothing more.
		tor.hashReqs[hashKey{root, 0}] = hashReq{pc: pa}
		tor.onHashesLocked(pa, hashes(0, 4, layer))
		// Another request outstanding: not all got.
		lf.got = append(lf.got, false)
		tor.hashReqs[hashKey{root, 0}] = hashReq{pc: pa}
		lf.checking = false
		tor.onHashesLocked(pa, hashes(0, 4, layer))
		lf.got = lf.got[:1]
		lf.checking = true
		delete(tor.layerParts, root)
		tor.layerParts[root] = &layerFetch{hashes: make([][32]byte, 4), got: make([]bool, 1)}
	})
	unblock()
	// The layer at last.
	locked(tor, func() { clear(tor.hashReqs) })
	locked(tor, tor.requestHashesLocked)
	asked().send(hashes(0, 4, layer))
	waitDone(t, tor)
	locked(tor, tor.requestHashesLocked) // the layer known: nothing to ask
	checkFiles(t, sdir, files)
	// Only the peer not to ask: it is asked all the same.
	b.conn.Close()
	waitPeerClosed(t, tor, pb)
	locked(tor, func() {
		if tor.hashPeerLocked(pa) != pa {
			t.Error("hashPeer of the only peer")
		}
	})
}

// TestWireHashRequests asks a v2 seed for hashes it may not give.
func TestWireHashRequests(t *testing.T) {
	sdir, mi, bare, _ := v2Torrent(t)
	ih := [20]byte(mi.Info.InfoHashV2().Truncate())
	var root [32]byte
	for _, f := range mi.Info.FileList() {
		if f.Length == 64<<10 {
			root = f.PiecesRoot
		}
	}
	// A torrent that knows no layers: a request asks for them to be
	// worked out, from the pieces had.
	c := newTestClient(t, sdir)
	tor, err := c.AddTorrent(bare, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "checked", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return !tor.checking
	})
	// A piece checked from storage, without its layer: it waits for it.
	var p0 *partial
	locked(tor, func() {
		p0 = tor.partials[0]
		p0.waitHashes = false
	})
	if p0 == nil {
		t.Fatal("piece 0 not waiting")
	}
	tor.verifyPiece(0, p0)
	locked(tor, func() {
		if !p0.waitHashes {
			t.Error("piece 0 not waiting for its layer")
		}
	})
	// Checked for a partial no longer the piece's.
	tor.verifyPiece(0, newPartial(0, 16<<10))
	r := dialRaw(t, c, ih, v2Peer)
	pc := peerOf(t, tor, r)
	ask := func(base, index, length uint32) {
		r.send(&peer.Message{Type: peer.MsgHashRequest, PiecesRoot: root, BaseLayer: base, Index: index, Length: length})
	}
	ask(0, 0, 4)
	r.expect("hash reject", isType(peer.MsgHashReject))
	ask(0, 0, 3) // not a power of two
	r.expect("hash reject", isType(peer.MsgHashReject))
	locked(tor, func() { pc.hashing = maxHashAnswers })
	ask(0, 0, 4)
	r.expect("hash reject", isType(peer.MsgHashReject))
	locked(tor, func() { pc.hashing = 0 })

	// computeLayers with the storage closed, with data missing, with
	// more to read than one job reads.
	tor.Stop()
	tor.verifyPiece(0, newPartial(0, 16<<10)) // no storage
	tor.computeLayers(&layerJob{files: []int{0}, buf: make([]byte, 16<<10)})
	tor.Start()
	waitFor(t, "restarted", func() bool { return tor.State() != StateStopped })
	files := make([]int, 70)
	tor.computeLayers(&layerJob{files: files, buf: make([]byte, 16<<10)})
	if err := os.Truncate(filepath.Join(sdir, "content", "dir0", "file0.bin"), 100); err != nil {
		t.Fatal(err)
	}
	tor.computeLayers(&layerJob{files: []int{0}, buf: make([]byte, 16<<10)})

	// A magnet's torrent before the info dictionary rejects them all.
	mc := newTestClient(t, t.TempDir(), memStorage)
	m := mi.Magnet()
	if _, err := mc.AddMagnet(m.String(), nil); err != nil {
		t.Fatal(err)
	}
	mr := dialRaw(t, mc, ih, v2Peer)
	mr.send(&peer.Message{Type: peer.MsgHashRequest, PiecesRoot: root, Index: 0, Length: 4})
	mr.expect("hash reject", isType(peer.MsgHashReject))
}
