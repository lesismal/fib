package bittorrent

import (
	"crypto/sha1"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bittorrent/peer"
)

// paddedInfo is a valid v1 info dictionary of about n bytes, made large by
// a key the parser skips, so that it is sent in as many metadata pieces as
// a test needs.
func paddedInfo(t *testing.T, n int) []byte {
	t.Helper()
	head := "d6:lengthi10e4:name1:a12:piece lengthi16384e6:pieces20:" + strings.Repeat("x", 20) + "1:z"
	pad := max(n-len(head)-len("e")-8, 1)
	raw := []byte(head + strconv.Itoa(pad) + ":" + strings.Repeat("p", pad) + "e")
	if _, err := metainfo.ParseInfo(raw); err != nil {
		t.Fatalf("padded info: %v", err)
	}
	return raw
}

// metaPieceOf is piece i of raw, as a data message carries it.
func metaPieceOf(raw []byte, i int) []byte {
	p, _ := peer.MetadataPiece(raw, i)
	return p
}

// addMagnetFor adds a torrent of the v1 info hash of raw by magnet link.
func addMagnetFor(t *testing.T, c *Client, raw []byte) (*Torrent, [20]byte) {
	t.Helper()
	ih := sha1.Sum(raw)
	tor, err := c.AddMagnet((&metainfo.Magnet{InfoHash: ih}).String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return tor, ih
}

// metaRequests waits for n ut_metadata requests to r and returns their
// pieces.
func metaRequests(t *testing.T, r *rawPeer, n int) []int {
	t.Helper()
	var pieces []int
	for len(pieces) < n {
		m := r.expect("metadata request", isExt(rawMetadataID))
		mm, err := peer.ParseMetadataMessage(m.Data)
		if err != nil {
			t.Fatal(err)
		}
		if mm.Type == peer.MetadataRequest {
			pieces = append(pieces, mm.Piece)
		}
	}
	return pieces
}

// serveMetadata answers r's ut_metadata requests with the pieces of raw
// until tor has its info dictionary.
func serveMetadata(t *testing.T, tor *Torrent, r *rawPeer, raw []byte) {
	t.Helper()
	deadline := time.After(wireTimeout)
	for {
		select {
		case <-tor.GotInfo():
			return
		case m, ok := <-r.msgs:
			if !ok {
				t.Fatal("closed while serving metadata")
			}
			if m.Keepalive || !isExt(rawMetadataID)(m) {
				continue
			}
			mm, err := peer.ParseMetadataMessage(m.Data)
			if err != nil || mm.Type != peer.MetadataRequest {
				continue
			}
			r.sendExt(clientMetadataID, metaData(mm.Piece, len(raw), metaPieceOf(raw, mm.Piece)))
		case <-deadline:
			t.Fatal("no info dictionary")
		}
	}
}

func isBanned(c *Client, a netip.AddrPort) bool { return c.banned(a, netip.AddrPort{}) }

// The first peer names a false metadata_size and sends pieces of it: the
// peer naming the true one is not shut out, the liar, who alone sent the
// mismatch, is banned, and the true size is fetched.
func TestMetadataFakeSize(t *testing.T) {
	raw := paddedInfo(t, 100)
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, ih := addMagnetFor(t, c, raw)

	liar := dialRaw(t, c, ih)
	liarPC := peerOf(t, tor, liar)
	fake := 2 * peer.MetadataPieceSize
	liar.sendExtHandshake(metaHandshake(fake))
	asked := metaRequests(t, liar, 2)

	honest := dialRaw(t, c, ih)
	honestPC := peerOf(t, tor, honest)
	honest.sendExtHandshake(metaHandshake(len(raw)))
	waitFor(t, "the honest size noted", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return honestPC.metaSize == len(raw)
	})
	var liarBan, honestBan netip.AddrPort
	locked(tor, func() {
		if honestPC.noMetadata {
			t.Error("a peer of another size than the first's is shut out")
		}
		if tor.meta == nil || tor.meta.Size() != fake {
			t.Error("the size first named is not the one fetched")
		}
		liarBan, honestBan = banAddr(liarPC), banAddr(honestPC)
	})

	for _, i := range asked {
		liar.sendExt(clientMetadataID, metaData(i, fake, make([]byte, len(metaPieceOf(make([]byte, fake), i)))))
	}
	liar.waitClosed()
	serveMetadata(t, tor, honest, raw)
	if !isBanned(c, liarBan) {
		t.Error("the peer that sent all of a mismatch is not banned")
	}
	if isBanned(c, honestBan) {
		t.Error("the honest peer is banned")
	}
}

// A peer that names a false size and then answers nothing holds the
// fetch up only until its requests time out maxMetadataStrikes times.
func TestMetadataStalledSize(t *testing.T) {
	raw := paddedInfo(t, 100)
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, ih := addMagnetFor(t, c, raw)

	liar := dialRaw(t, c, ih)
	liarPC := peerOf(t, tor, liar)
	liar.sendExtHandshake(metaHandshake(3 * peer.MetadataPieceSize))
	metaRequests(t, liar, 3)
	honest := dialRaw(t, c, ih)
	honestPC := peerOf(t, tor, honest)
	honest.sendExtHandshake(metaHandshake(len(raw)))
	waitFor(t, "the honest size noted", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return honestPC.metaSize == len(raw)
	})
	// The ticks of the time it takes, each a retry later.
	for k := 1; k <= maxMetadataStrikes; k++ {
		locked(tor, func() {
			tor.tickMetadataLocked(time.Now().Add(time.Duration(k) * 2 * metadataRetry))
			for _, pc := range tor.peers {
				tor.requestMetadataLocked(pc)
			}
		})
	}
	serveMetadata(t, tor, honest, raw)
	locked(tor, func() {
		if liarPC.metaStrikes < maxMetadataStrikes {
			t.Errorf("%d strikes", liarPC.metaStrikes)
		}
	})
}

// A piece of metadata no one asked the peer for is dropped: a peer can
// neither overwrite what another sent nor spoil an assembly near its end.
func TestMetadataUnrequestedPiece(t *testing.T) {
	raw := paddedInfo(t, peer.MetadataPieceSize+100)
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, ih := addMagnetFor(t, c, raw)

	honest := dialRaw(t, c, ih)
	honest.sendExtHandshake(metaHandshake(len(raw)))
	metaRequests(t, honest, 2)
	honest.sendExt(clientMetadataID, metaData(0, len(raw), metaPieceOf(raw, 0)))
	waitFor(t, "piece 0", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return tor.meta.Have(0)
	})

	attacker := dialRaw(t, c, ih)
	attackerPC := peerOf(t, tor, attacker)
	attacker.sendExtHandshake(metaHandshake(len(raw)))
	bad0 := make([]byte, len(metaPieceOf(raw, 0)))
	bad1 := make([]byte, len(metaPieceOf(raw, 1)))
	attacker.sendExt(clientMetadataID, metaData(1, len(raw), bad1))
	attacker.sendExt(clientMetadataID, metaData(0, len(raw), bad0))
	// A have after them: once it is recorded, they were handled.
	attacker.send(&peer.Message{Type: peer.MsgHave, Index: 3})
	waitFor(t, "the attacker's messages handled", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return len(attackerPC.haves) == 1
	})
	locked(tor, func() {
		if tor.meta == nil || !tor.meta.Have(0) || tor.meta.Have(1) {
			t.Error("unrequested pieces were taken")
		}
	})
	honest.sendExt(clientMetadataID, metaData(1, len(raw), metaPieceOf(raw, 1)))
	select {
	case <-tor.GotInfo():
	case <-time.After(wireTimeout):
		t.Fatal("no info dictionary")
	}
}

// A mismatch of pieces from several peers bans no one at once: every
// piece is fetched again from one peer, and the peer whose piece was not
// the true one is banned once the dictionary is had.
func TestMetadataMismatchSeveralPeers(t *testing.T) {
	raw := paddedInfo(t, 5*peer.MetadataPieceSize+100) // six pieces
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, ih := addMagnetFor(t, c, raw)

	honest := dialRaw(t, c, ih)
	honestPC := peerOf(t, tor, honest)
	honest.sendExtHandshake(metaHandshake(len(raw)))
	hp := metaRequests(t, honest, 4)
	liar := dialRaw(t, c, ih)
	liarPC := peerOf(t, tor, liar)
	liar.sendExtHandshake(metaHandshake(len(raw)))
	lp := metaRequests(t, liar, 2)
	var liarBan, honestBan netip.AddrPort
	locked(tor, func() { liarBan, honestBan = banAddr(liarPC), banAddr(honestPC) })

	for _, i := range hp {
		honest.sendExt(clientMetadataID, metaData(i, len(raw), metaPieceOf(raw, i)))
	}
	waitFor(t, "the honest pieces", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return len(tor.meta.Missing(nil)) == 2
	})
	liar.sendExt(clientMetadataID, metaData(lp[0], len(raw), metaPieceOf(raw, lp[0])))
	liar.sendExt(clientMetadataID, metaData(lp[1], len(raw), make([]byte, len(metaPieceOf(raw, lp[1])))))
	waitFor(t, "the mismatch", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return tor.metaSingle && len(tor.metaRecords) == 6
	})
	if isBanned(c, liarBan) || isBanned(c, honestBan) {
		t.Fatal("a peer banned for a mismatch of several peers' pieces")
	}
	// The liar leaves; the honest peer sends it all.
	liar.conn.Close()
	waitFor(t, "the liar gone", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return liarPC.closed
	})
	serveMetadata(t, tor, honest, raw)
	if !isBanned(c, liarBan) {
		t.Error("the peer that sent a wrong piece is not banned")
	}
	if isBanned(c, honestBan) {
		t.Error("the honest peer is banned")
	}
	locked(tor, func() {
		if tor.metaRecords != nil {
			t.Error("records kept after the dictionary was had")
		}
	})
}

// Metadata that hashes to the info hash but names a piece length of 2^59
// is refused, not allocated: the fetch stops, and the client lives on.
func TestMetadataHugePieceLength(t *testing.T) {
	raw := []byte("d6:lengthi10e4:name1:a12:piece lengthi" + strconv.FormatInt(1<<59, 10) +
		"e6:pieces20:" + strings.Repeat("x", 20) + "e")
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, ih := addMagnetFor(t, c, raw)
	r := dialRaw(t, c, ih)
	r.sendExtHandshake(metaHandshake(len(raw)))
	r.expect("metadata request", isExt(rawMetadataID))
	r.sendExt(clientMetadataID, metaData(0, len(raw), raw))
	waitFor(t, "the metadata refused", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return tor.metaDead && tor.meta == nil
	})
	if tor.Info() != nil {
		t.Fatal("an info dictionary of a 2^59 byte piece taken")
	}
	// No longer asked of anyone.
	locked(tor, func() {
		tor.tickMetadataLocked(time.Now())
		if tor.meta != nil {
			t.Error("the fetch started again")
		}
	})
}

// Have messages before the info dictionary are kept once each, and no
// more than maxEarlyHaves of them.
func TestEarlyHavesBounded(t *testing.T) {
	raw := paddedInfo(t, 100)
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, ih := addMagnetFor(t, c, raw)
	r := dialRaw(t, c, ih)
	pc := peerOf(t, tor, r)
	var ms []*peer.Message
	for range 100 {
		ms = append(ms, &peer.Message{Type: peer.MsgHave, Index: 7})
	}
	for i := range 2 * maxEarlyHaves {
		ms = append(ms, &peer.Message{Type: peer.MsgHave, Index: uint32(i) * 1000})
	}
	r.send(ms...)
	// A bitfield after them: once it is recorded, they were handled.
	r.send(&peer.Message{Type: peer.MsgBitfield, Data: []byte{0x80}})
	waitFor(t, "the haves handled", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return pc.rawBits != nil
	})
	locked(tor, func() {
		if len(pc.haves) != maxEarlyHaves {
			t.Errorf("%d haves kept, want %d", len(pc.haves), maxEarlyHaves)
		}
		if _, ok := pc.haves[7]; !ok {
			t.Error("the first have is lost")
		}
	})
}
