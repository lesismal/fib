package bittorrent

import (
	"crypto/sha1"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bittorrent/peer"
)

// The IDs a rawPeer announces for the extensions, and the client's own.
const (
	rawMetadataID    = 3
	rawPexID         = 4
	clientMetadataID = 1
	clientPexID      = 2
)

func metaHandshake(size int) *peer.ExtendedHandshake {
	return &peer.ExtendedHandshake{M: map[string]int{peer.ExtMetadata: rawMetadataID, peer.ExtPex: rawPexID}, MetadataSize: size}
}

func metaData(piece, total int, data []byte) []byte {
	return peer.AppendMetadataMessage(nil, &peer.MetadataMessage{Type: peer.MetadataData, Piece: piece, TotalSize: total, Data: data})
}

func isExt(id uint8) func(*peer.Message) bool {
	return func(m *peer.Message) bool { return m.Type == peer.MsgExtended && m.ExtendedID == id }
}

// TestWireMetadata fetches a torrent's info dictionary from peers by
// hand (BEP 9), through what peers may get wrong on the way.
func TestWireMetadata(t *testing.T) {
	sdir := t.TempDir()
	sizes := make([]int, 500) // an info dictionary of two metadata pieces
	for i := range sizes {
		sizes[i] = 1
	}
	testFiles(t, sdir, "content", sizes...)
	mi := buildTorrent(t, sdir, "content", metainfo.V1, 16<<10)
	raw := mi.InfoBytes
	if peer.MetadataPieces(len(raw)) != 2 {
		t.Fatalf("%d bytes of metadata", len(raw))
	}
	ih := [20]byte(mi.Info.InfoHashV1())
	c := newTestClient(t, t.TempDir(), memStorage)
	m := mi.Magnet()
	m.InfoHashV2 = metainfo.InfoHashV2{}
	tor, err := c.AddMagnet(m.String(), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Before the info dictionary: what a peer has is kept for later.
	withBits := dialRaw(t, c, ih)
	withBits.send(&peer.Message{Type: peer.MsgBitfield, Data: []byte{0x80}})
	withHave := dialRaw(t, c, ih)
	withHave.send(&peer.Message{Type: peer.MsgHave, Index: 0})
	badBits := dialRaw(t, c, ih)
	badBits.send(&peer.Message{Type: peer.MsgBitfield, Data: []byte{0x80, 0, 0}})
	for _, r := range []*rawPeer{withBits, withHave, badBits} {
		pc := peerOf(t, tor, r)
		waitFor(t, "have recorded", func() bool {
			tor.mu.Lock()
			defer tor.mu.Unlock()
			return pc.rawBits != nil || len(pc.haves) > 0
		})
	}
	// Metadata before anyone said its size: dropped.
	early := dialRaw(t, c, ih)
	earlyPC := peerOf(t, tor, early)
	early.sendExt(clientMetadataID, metaData(0, len(raw), raw[:peer.MetadataPieceSize]))
	// No extended handshake yet: nothing to do; a tick asks no one.
	tor.onExtended(earlyPC, &peer.Message{Type: peer.MsgExtended})
	tor.tick(time.Now(), time.Second)

	// Peers without ut_metadata, with a size too large.
	none := dialRaw(t, c, ih)
	none.sendExtHandshake(&peer.ExtendedHandshake{M: map[string]int{peer.ExtPex: rawPexID}})
	huge := dialRaw(t, c, ih)
	huge.sendExtHandshake(metaHandshake(1 << 30))
	// A peer listening at a banned address.
	c.Ban(netip.MustParseAddrPort("127.0.0.1:7777"))
	banned := dialRaw(t, c, ih)
	h := metaHandshake(len(raw))
	h.Port = 7777
	banned.sendExtHandshake(h)
	banned.waitClosed()

	// The peer that has it: asked for both pieces.
	good := dialRaw(t, c, ih)
	goodPC := peerOf(t, tor, good)
	good.sendExtHandshake(metaHandshake(len(raw)))
	good.expect("metadata request", isExt(rawMetadataID))
	// Another, of another size; one asked for nothing yet, that rejects.
	other := dialRaw(t, c, ih)
	other.sendExtHandshake(metaHandshake(len(raw) + 1))
	rejecter := dialRaw(t, c, ih)
	rejecter.sendExtHandshake(metaHandshake(len(raw)))
	rejecter.sendExt(clientMetadataID, peer.AppendMetadataMessage(nil, &peer.MetadataMessage{Type: peer.MetadataReject, Piece: 0}))
	// One sending a piece of the wrong total size, one a malformed
	// message, one a malformed and a good PEX message, the second too
	// soon after the first.
	wrong := dialRaw(t, c, ih)
	wrong.sendExtHandshake(metaHandshake(len(raw)))
	wrong.sendExt(clientMetadataID, metaData(0, len(raw)+5, raw[:peer.MetadataPieceSize]))
	bad := dialRaw(t, c, ih)
	bad.sendExtHandshake(metaHandshake(len(raw)))
	bad.sendExt(clientMetadataID, []byte("garbage"))
	bad.waitClosed()
	pexPeer := dialRaw(t, c, ih)
	pexPeer.sendExtHandshake(metaHandshake(len(raw)))
	pexPeer.sendExt(clientPexID, []byte("garbage"))
	pex := &peer.Pex{Added: []peer.PexPeer{
		{Addr: netip.MustParseAddrPort("10.0.0.1:6881"), Flags: peer.PexUTP},
		{Addr: netip.MustParseAddrPort("10.0.0.2:6881")},
	}}
	pb, err := pex.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	pexPeer.sendExt(clientPexID, pb)
	pexPeer.sendExt(clientPexID, pb)
	waitFor(t, "peers from PEX", func() bool { return tor.Stats().Candidates >= 2 })

	// The first piece, then a bad second: the whole is fetched again.
	good.sendExt(clientMetadataID, metaData(0, len(raw), raw[:peer.MetadataPieceSize]))
	bad2 := append([]byte(nil), raw[peer.MetadataPieceSize:]...)
	bad2[0] ^= 0xff
	good.sendExt(clientMetadataID, metaData(1, len(raw), bad2))
	waitFor(t, "metadata fetched again", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return tor.meta != nil && len(tor.meta.Missing(nil)) == 2
	})
	good.sendExt(clientMetadataID, metaData(0, len(raw), raw[:peer.MetadataPieceSize]))
	good.sendExt(clientMetadataID, metaData(1, len(raw), raw[peer.MetadataPieceSize:]))
	select {
	case <-tor.GotInfo():
	case <-time.After(wireTimeout):
		t.Fatal("no info dictionary")
	}
	badBits.waitClosed()
	locked(tor, func() {
		if goodPC.bits == nil || goodPC.bits.Len() != 1 {
			t.Error("bits of the good peer")
		}
	})
}

// TestWireMetadataUnparsable gets metadata that matches the info hash
// but is no info dictionary.
func TestWireMetadataUnparsable(t *testing.T) {
	raw := []byte("not an info dictionary")
	ih := sha1.Sum(raw)
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, err := c.AddMagnet((&metainfo.Magnet{InfoHash: ih}).String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	r := dialRaw(t, c, ih)
	r.sendExtHandshake(metaHandshake(len(raw)))
	r.expect("metadata request", isExt(rawMetadataID))
	r.sendExt(clientMetadataID, metaData(0, len(raw), raw))
	waitFor(t, "metadata dropped", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return tor.meta == nil
	})
}

// TestWireMetadataNoStorage gets an info dictionary whose storage cannot
// be opened: the torrent fails, and fails again when started.
func TestWireMetadataNoStorage(t *testing.T) {
	_, mi := wireTorrent(t, 1)
	ih := [20]byte(mi.Info.InfoHashV1())
	c := newTestClient(t, t.TempDir(), func(c *Config) {
		c.Storage = func(*metainfo.Info) (Storage, error) { return nil, errors.New("no storage") }
	})
	m := mi.Magnet()
	m.InfoHashV2 = metainfo.InfoHashV2{}
	tor, err := c.AddMagnet(m.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	r := dialRaw(t, c, ih)
	r.sendExtHandshake(metaHandshake(len(mi.InfoBytes)))
	r.expect("metadata request", isExt(rawMetadataID))
	r.sendExt(clientMetadataID, metaData(0, len(mi.InfoBytes), mi.InfoBytes))
	waitTorrentState(t, tor, StateError)
	if tor.Err() == nil {
		t.Fatal("no error")
	}
	tor.Start()
	if tor.State() != StateError {
		t.Fatalf("started: %v", tor.State())
	}
	if err := tor.Recheck(); err == nil {
		t.Fatal("recheck in StateError: no error")
	}
	// The info dictionary of another torrent.
	_, mi2 := wireTorrent(t, 2)
	vdir := t.TempDir()
	testFiles(t, vdir, "x", 20_000)
	v2 := buildTorrent(t, vdir, "x", metainfo.V2, 16<<10).Info
	locked(tor, func() {
		tor.info = nil
		if err := tor.setInfoLocked(mi2.Info); err == nil {
			t.Error("info of another torrent: no error")
		}
		tor.ih = metainfo.InfoHash{}
		tor.ih2 = metainfo.InfoHashV2{1}
		if err := tor.setInfoLocked(v2); err == nil {
			t.Error("v2 info of another torrent: no error")
		}
	})
}
