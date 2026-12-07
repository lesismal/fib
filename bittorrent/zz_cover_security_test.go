package bittorrent

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/peer"
)

// metaReqsOf counts the ut_metadata requests in flight to pc. tor.mu held.
func metaReqsOf(tor *Torrent, pc *peerConn) int {
	n := 0
	for _, r := range tor.metaReqs {
		if r.pc == pc {
			n++
		}
	}
	return n
}

// A peer that rejects a ut_metadata request, or answers one with a piece
// the assembly cannot take, is asked no more: the requests in flight to it
// are forgotten, so that another peer is asked for those pieces at once,
// and the fetch completes from it. Neither is a ban: a peer may not have
// the dictionary, and a piece of the wrong length spoils nothing.
func TestMetadataPeerThatCannotServe(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(raw []byte, piece int) []byte
	}{
		{"reject", func(_ []byte, piece int) []byte {
			return peer.AppendMetadataMessage(nil, &peer.MetadataMessage{Type: peer.MetadataReject, Piece: piece})
		}},
		{"piece of the wrong length", func(raw []byte, piece int) []byte {
			return metaData(piece, len(raw), metaPieceOf(raw, piece)[:10])
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := paddedInfo(t, peer.MetadataPieceSize+100) // two pieces
			c := newTestClient(t, t.TempDir(), memStorage)
			tor, ih := addMagnetFor(t, c, raw)

			a := dialRaw(t, c, ih)
			aPC := peerOf(t, tor, a)
			a.sendExtHandshake(metaHandshake(len(raw)))
			asked := metaRequests(t, a, 2)
			locked(tor, func() {
				// Requests younger than metadataRetry are left waiting,
				// and strike no one.
				tor.tickMetadataLocked(time.Now())
				if n := metaReqsOf(tor, aPC); n != 2 || aPC.metaStrikes != 0 {
					t.Fatalf("after a tick: %d requests in flight, %d strikes", n, aPC.metaStrikes)
				}
			})

			a.sendExt(clientMetadataID, tc.answer(raw, asked[0]))
			waitFor(t, "the answer handled", func() bool {
				tor.mu.Lock()
				defer tor.mu.Unlock()
				return aPC.noMetadata
			})
			var aBan netip.AddrPort
			locked(tor, func() {
				if n := len(tor.metaReqs); n != 0 {
					t.Errorf("%d requests still in flight", n)
				}
				if tor.meta == nil || tor.meta.Have(asked[0]) {
					t.Error("the answer was taken as a piece")
				}
				aBan = banAddr(aPC)
			})
			if isBanned(c, aBan) {
				t.Error("a peer that could not serve the metadata is banned")
			}

			b := dialRaw(t, c, ih)
			b.sendExtHandshake(metaHandshake(len(raw)))
			got := metaRequests(t, b, 2)
			slices.Sort(got)
			if !slices.Equal(got, []int{0, 1}) {
				t.Fatalf("the next peer was asked for %v, want both pieces", got)
			}
			// Answer the two requests already read, then serve the rest.
			for _, i := range got {
				b.sendExt(clientMetadataID, metaData(i, len(raw), metaPieceOf(raw, i)))
			}
			select {
			case <-tor.GotInfo():
			case <-time.After(wireTimeout):
				t.Fatal("no info dictionary")
			}
		})
	}
}

// A request that cannot be sent, here because the peer's later extended
// handshake withdrew ut_metadata (BEP 10: an ID of 0 disables it) while the
// torrent had yet to hear of it, stops the peer being asked, rather than
// leaving a request recorded that never left.
func TestMetadataRequestThatCannotBeSent(t *testing.T) {
	raw := paddedInfo(t, peer.MetadataPieceSize+100)
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, ih := addMagnetFor(t, c, raw)

	a := dialRaw(t, c, ih)
	aPC := peerOf(t, tor, a)
	a.sendExtHandshake(metaHandshake(len(raw)))
	metaRequests(t, a, 2)

	locked(tor, func() {
		// The torrent's lock holds the handshake's handling back; the
		// connection takes it in before.
		a.sendExtHandshake(&peer.ExtendedHandshake{M: map[string]int{peer.ExtMetadata: 0}})
		deadline := time.Now().Add(wireTimeout)
		for aPC.c.RemoteExtensions().ID(peer.ExtMetadata) != 0 {
			if time.Now().After(deadline) {
				t.Fatal("the later extended handshake was not read")
			}
			time.Sleep(time.Millisecond)
		}
		// The requests time out, and are to be sent again.
		tor.tickMetadataLocked(time.Now().Add(2 * metadataRetry))
		if len(tor.metaReqs) != 0 || aPC.metaStrikes != 1 || !aPC.canServeMetadata() {
			t.Fatalf("after the retry: %d requests, %d strikes", len(tor.metaReqs), aPC.metaStrikes)
		}
		tor.requestMetadataLocked(aPC)
		if !aPC.noMetadata {
			t.Error("a peer that cannot be sent requests is still asked")
		}
		if n := len(tor.metaReqs); n != 0 {
			t.Errorf("%d requests recorded that were not sent", n)
		}
	})
}

// The pieces of failed assemblies kept for the ban of the peers that sent
// wrong ones are bounded: at most 8 records of a piece, and at most
// maxMetadataRecords pieces, past which a mismatch records nothing more,
// yet still turns to fetching from one peer at a time.
func TestMetadataMismatchRecordsBounded(t *testing.T) {
	raw := paddedInfo(t, peer.MetadataPieceSize+100)
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, _ := addMagnetFor(t, c, raw)
	x := netip.MustParseAddrPort("192.0.2.1:0")
	y := netip.MustParseAddrPort("192.0.2.2:0")
	size := 2 * peer.MetadataPieceSize

	// mismatch runs a mismatch of an assembly of size whose piece 0 came
	// from x and piece 1 from y.
	mismatch := func() {
		a, err := peer.NewMetadataAssembler(size, 0)
		if err != nil {
			t.Fatal(err)
		}
		tor.resetMetadataLocked(a)
		tor.metaFrom[0] = blockRecord{from: x, sum: [20]byte{1}}
		tor.metaFrom[1] = blockRecord{from: y, sum: [20]byte{2}}
		tor.metaSingle = false
		tor.metadataMismatchLocked()
	}

	locked(tor, func() {
		full := make([]blockRecord, 8)
		tor.metaRecords = map[metaKey][]blockRecord{{size, 0}: full}
		mismatch()
		if n := len(tor.metaRecords[metaKey{size, 0}]); n != 8 {
			t.Errorf("piece 0 has %d records, want at most 8", n)
		}
		if recs := tor.metaRecords[metaKey{size, 1}]; len(recs) != 1 || recs[0].from != y {
			t.Errorf("piece 1's records %v, want y's", recs)
		}
		if !tor.metaSingle || tor.meta != nil {
			t.Error("the mismatch did not start over from one peer at a time")
		}

		tor.metaRecords = make(map[metaKey][]blockRecord, maxMetadataRecords)
		for i := range maxMetadataRecords {
			tor.metaRecords[metaKey{1 + i, 0}] = nil
		}
		mismatch()
		if n := len(tor.metaRecords); n != maxMetadataRecords {
			t.Errorf("%d pieces recorded, want at most %d", n, maxMetadataRecords)
		}
		if _, ok := tor.metaRecords[metaKey{size, 0}]; ok {
			t.Error("a piece recorded past maxMetadataRecords")
		}
		if !tor.metaSingle {
			t.Error("the mismatch did not turn to one peer at a time")
		}
	})
	for _, a := range []netip.AddrPort{x, y} {
		if isBanned(c, a) {
			t.Errorf("%v banned for a mismatch of several peers' pieces", a)
		}
	}
}

// A connection a peer starts over uTP while the client's connections, dials
// and incoming handshakes are at MaxConns is closed at once, before it
// costs a handshake; once there is room, one is served.
func TestUTPInboundAtMaxConns(t *testing.T) {
	c := newTestClient(t, t.TempDir(), memStorage, func(cfg *Config) { cfg.MaxConns = 2 })
	other := newTestClient(t, t.TempDir(), memStorage)
	if c.utp == nil || other.utp == nil {
		t.Skip("no uTP")
	}
	raw := paddedInfo(t, 100)
	_, ih := addMagnetFor(t, c, raw)
	to := netip.MustParseAddrPort(addrOf(c))
	tryDial := func() (net.Conn, error) {
		ctx, cancel := context.WithTimeout(context.Background(), wireTimeout)
		defer cancel()
		conn, err := other.utp.DialAddrPort(ctx, to)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(wireTimeout))
		return conn, nil
	}
	dial := func() net.Conn {
		conn, err := tryDial()
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}

	// Two dials in flight fill MaxConns. The connection past it is closed at
	// once: its reset may reach the dialer before the dial is done, which
	// then fails, or after, when the first read fails. A timeout is neither.
	c.halfOpen.Add(2)
	if !c.connsFull() {
		c.halfOpen.Add(-2)
		t.Fatal("connections not full")
	}
	conn, err := tryDial()
	if err == nil {
		_, err = conn.Read(make([]byte, 1))
	}
	c.halfOpen.Add(-2)
	var ne net.Error
	if err == nil || errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("a uTP connection past MaxConns read %v, want it closed", err)
	}
	if n := c.server.Handshaking(); n != 0 {
		t.Fatalf("%d incoming handshakes", n)
	}

	conn = dial()
	h := peer.Handshake{InfoHash: ih, PeerID: peer.NewPeerID("-TT0001-")}
	h.Reserved.SetExtended(true)
	if _, err := conn.Write(peer.AppendHandshake(nil, &h)); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, peer.HandshakeLen)
	if _, err := io.ReadFull(conn, b); err != nil {
		t.Fatalf("a uTP connection with room was not served: %v", err)
	}
	if got, err := peer.ParseHandshake(b); err != nil || got.InfoHash != ih {
		t.Fatalf("handshake %v, %v", got.InfoHash, err)
	}
}
