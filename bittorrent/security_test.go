package bittorrent

import (
	"encoding/binary"
	"io"
	"math"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bittorrent/peer"
)

// TestHashProofBounded: proof layers past the tree's height ask for
// uncles that do not exist, and cost nothing for it.
func TestHashProofBounded(t *testing.T) {
	layer := make([]byte, 8*32)
	for _, proof := range []int{3, 4, math.MaxInt32, int(^uint32(0)), -1} {
		got := hashProof(layer, 0, 0, 2, proof)
		want := 32 * (2 + 2) // two hashes, the uncles of layers 1 and 2
		if proof < 0 {
			want = 32 * 2
		}
		if len(got) != want || cap(got) > 32*(2+3) {
			t.Fatalf("proof layers %d: %d bytes, capacity %d", proof, len(got), cap(got))
		}
	}
}

// TestHashRequestProofLayers: a hash request whose proof layers pass the
// tree's height is rejected, as libtorrent rejects it, rather than
// answered with an allocation the peer sizes.
func TestHashRequestProofLayers(t *testing.T) {
	sdir, mi, _, _ := v2Torrent(t)
	ih := [20]byte(mi.Info.InfoHashV2().Truncate())
	var root [32]byte
	for _, f := range mi.Info.FileList() {
		if f.Length == 64<<10 {
			root = f.PiecesRoot
		}
	}
	layer := mi.PieceLayers[root]
	if len(layer) != 4*32 {
		t.Fatal("no layer of the large file")
	}
	c := newTestClient(t, sdir)
	tor, err := c.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "checked", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return !tor.checking
	})
	r := dialRaw(t, c, ih, v2Peer)
	peerOf(t, tor, r)
	base := uint32(log2(mi.Info.PieceLength / metainfo.BlockSize))
	ask := func(proof uint32) *peer.Message {
		t.Helper()
		r.send(&peer.Message{Type: peer.MsgHashRequest, PiecesRoot: root, BaseLayer: base, Index: 0, Length: 2, ProofLayers: proof})
		return r.expect("hash answer", func(m *peer.Message) bool {
			return !m.Keepalive && (m.Type == peer.MsgHashes || m.Type == peer.MsgHashReject)
		})
	}
	// Four hashes: a tree two layers high above the piece layer.
	if m := ask(2); m.Type != peer.MsgHashes || len(m.Data) != 3*32 {
		t.Fatalf("proof of 2 layers: %v, %d bytes", m.Type, len(m.Data))
	}
	for _, proof := range []uint32{3, 1 << 20, math.MaxUint32} {
		if m := ask(proof); m.Type != peer.MsgHashReject || m.ProofLayers != proof {
			t.Fatalf("proof of %d layers: %v", proof, m.Type)
		}
	}
	// The connection stays, and is answered still.
	if m := ask(0); m.Type != peer.MsgHashes || len(m.Data) != 2*32 {
		t.Fatalf("no proof: %v, %d bytes", m.Type, len(m.Data))
	}
}

// TestMetadataRequestFlood: a peer that asks for a 16 KiB metadata piece
// many times over, and reads nothing meanwhile, gets rejects once a
// MaxQueuedBytes waits for it, not the thousands of pieces it asked for.
func TestMetadataRequestFlood(t *testing.T) {
	sdir := t.TempDir()
	sizes := make([]int, 500) // an info dictionary of two metadata pieces
	for i := range sizes {
		sizes[i] = 1
	}
	testFiles(t, sdir, "content", sizes...)
	mi := buildTorrent(t, sdir, "content", metainfo.V1, 16<<10)
	ih := [20]byte(mi.Info.InfoHashV1())
	c := newTestClient(t, sdir)
	tor, err := c.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}

	conn, err := net.DialTimeout("tcp", addrOf(c), wireTimeout)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(4 << 10)
	}
	h := peer.Handshake{InfoHash: ih, PeerID: peer.NewPeerID("-TT0001-")}
	h.Reserved.SetExtended(true)
	h.Reserved.SetFast(true)
	_ = conn.SetDeadline(time.Now().Add(transferTimeout))
	if _, err := conn.Write(peer.AppendHandshake(nil, &h)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, make([]byte, peer.HandshakeLen)); err != nil {
		t.Fatal(err)
	}
	const n = 4096 // 64 MiB of metadata asked for
	ext, err := metaHandshake(0).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	b := peer.AppendMessage(nil, &peer.Message{Type: peer.MsgExtended, ExtendedID: 0, Data: ext})
	req := peer.AppendMetadataMessage(nil, &peer.MetadataMessage{Type: peer.MetadataRequest, Piece: 0})
	for range n {
		b = peer.AppendMessage(b, &peer.Message{Type: peer.MsgExtended, ExtendedID: clientMetadataID, Data: req})
	}
	// Last, a message whose effect shows every request was handled.
	b = peer.AppendMessage(b, &peer.Message{Type: peer.MsgInterested})
	if _, err := conn.Write(b); err != nil {
		t.Fatal(err)
	}
	var pc *peerConn
	waitFor(t, "peer connection", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		for _, p := range tor.peers {
			if p.c.PeerID() == h.PeerID {
				pc = p
				return true
			}
		}
		return false
	})
	waitFor(t, "requests handled", pc.c.PeerInterested)

	// Now read the answers.
	var parser peer.Parser
	data, rejects := 0, 0
	buf := make([]byte, 64<<10)
	for data+rejects < n {
		k, err := conn.Read(buf)
		if k > 0 {
			ferr := parser.Feed(buf[:k], func(m *peer.Message) error {
				if m.Keepalive || m.Type != peer.MsgExtended || m.ExtendedID != rawMetadataID {
					return nil
				}
				mm, err := peer.ParseMetadataMessage(m.Data)
				if err != nil {
					return err
				}
				switch mm.Type {
				case peer.MetadataData:
					data++
				case peer.MetadataReject:
					rejects++
				}
				return nil
			})
			if ferr != nil {
				t.Fatal(ferr)
			}
		}
		if err != nil {
			t.Fatalf("after %d pieces and %d rejects: %v", data, rejects, err)
		}
	}
	if rejects == 0 || data > n/4 {
		t.Fatalf("%d pieces and %d rejects for %d requests", data, rejects, n)
	}
}

// TestUTPInboundLimits: a flood of uTP SYNs costs the client no more
// connections than its uTP socket's bound, nor more handshakes than
// MaxHalfOpen, and incoming connections count against MaxConns.
func TestUTPInboundLimits(t *testing.T) {
	def := newTestClient(t, t.TempDir(), memStorage)
	if got, want := def.cfg.UTPMaxConns, max(DefaultUTPMaxConns, 2*(DefaultMaxConns+DefaultMaxHalfOpen)); got != want {
		t.Fatalf("UTPMaxConns %d, want %d", got, want)
	}

	c := newTestClient(t, t.TempDir(), memStorage, func(cfg *Config) {
		cfg.MaxConns = 4
		cfg.MaxHalfOpen = 2
		cfg.UTPMaxConns = 8
	})
	if c.utp == nil {
		t.Skip("no uTP")
	}
	if c.server.Config().MaxHandshaking != 2 {
		t.Fatalf("MaxHandshaking %d", c.server.Config().MaxHandshaking)
	}
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	to := net.UDPAddrFromAddrPort(netip.MustParseAddrPort(addrOf(c)))
	// Answers are read and dropped, so that the client's sends do not
	// fail for a full buffer.
	go func() {
		b := make([]byte, 2048)
		for {
			_ = udp.SetReadDeadline(time.Now().Add(transferTimeout))
			if _, _, err := udp.ReadFrom(b); err != nil {
				return
			}
		}
	}()
	most := 0
	for id := range 200 {
		var syn [20]byte
		syn[0] = 4<<4 | 1 // ST_SYN, version 1
		binary.BigEndian.PutUint16(syn[2:], uint16(id*2))
		binary.BigEndian.PutUint32(syn[12:], 1<<20)
		binary.BigEndian.PutUint16(syn[16:], 1)
		if _, err := udp.WriteTo(syn[:], to); err != nil {
			t.Fatal(err)
		}
		if l := c.utp.Mux().Len(); l > most {
			most = l
		}
		if hs := c.server.Handshaking(); hs > 2 {
			t.Fatalf("%d incoming handshakes", hs)
		}
	}
	waitFor(t, "SYNs handled", func() bool { return c.server.Handshaking() > 0 })
	if most > 8 || c.utp.Mux().Len() > 8 {
		t.Fatalf("%d uTP connections, at most %d", c.utp.Mux().Len(), most)
	}
	// Incoming handshakes count against MaxConns, as dials do: with
	// three dials in flight, the one handshaking or more fill it.
	c.halfOpen.Add(3)
	full := c.connsFull()
	c.halfOpen.Add(-3)
	if !full {
		t.Fatal("connections not full")
	}
}
