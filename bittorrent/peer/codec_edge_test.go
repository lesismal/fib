package peer

import (
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/bencode"
	"github.com/lesismal/fib/bittorrent/metainfo"
)

func TestCodecEdges(t *testing.T) {
	if got := AllowedFastSet(netip.MustParseAddr("10.1.2.3"), [20]byte{1}, 3, 10); len(got) != 3 {
		t.Fatalf("k over pieces: %v", got)
	}
	if got := AllowedFastSet(netip.MustParseAddr("10.1.2.3"), [20]byte{1}, 0, 10); got != nil {
		t.Fatalf("no pieces: %v", got)
	}
	var h Handshake
	if err := ParseHandshakeHeader(make([]byte, 10), &h); err == nil {
		t.Fatal("short handshake header")
	}
	id := NewPeerID("-FB0001-")
	id[3] = 0x01
	if _, _, ok := PeerIDClient(id); ok {
		t.Fatal("control byte in an Azureus ID")
	}
	if CompactAddr(netip.Addr{}) != nil {
		t.Fatal("compact of no address")
	}
}

func TestMessageStrings(t *testing.T) {
	if s := MessageType(99).String(); s != "message 99" {
		t.Fatal(s)
	}
	for m, want := range map[*Message]string{
		{Keepalive: true}:                                     "keepalive",
		{Type: MsgHave, Index: 3}:                             "have 3",
		{Type: MsgRequest, Index: 1, Begin: 2, Length: 3}:     "request 1+2:3",
		{Type: MsgPiece, Index: 1, Begin: 2, Data: []byte{0}}: "piece 1+2:1",
		{Type: MsgPort, Port: 6881}:                           "port 6881",
		{Type: MsgExtended, ExtendedID: 2, Data: []byte{1}}:   "extended 2 (1 bytes)",
		{Type: MsgBitfield, Data: []byte{1, 2}}:               "bitfield (2 bytes)",
		{Type: MsgHaveAll}:                                    "have all",
	} {
		if s := m.String(); s != want {
			t.Errorf("%q, want %q", s, want)
		}
	}
}

func TestParserBuffered(t *testing.T) {
	nop := func(*Message) error { return nil }

	// A length prefix that comes a byte at a time, and is too long.
	p := Parser{MaxLength: 100}
	for _, b := range []byte{0, 0, 1} {
		if err := p.Feed([]byte{b}, nop); err != nil {
			t.Fatal(err)
		}
	}
	var me *MessageError
	if err := p.Feed([]byte{0}, nop); !errors.As(err, &me) || !strings.Contains(me.Error(), "longer than 100") {
		t.Fatalf("long: %v", err)
	}

	// A malformed message that comes in parts.
	p = Parser{}
	if err := p.Feed([]byte{0, 0, 0, 2, byte(MsgChoke)}, nop); err != nil {
		t.Fatal(err)
	}
	if err := p.Feed([]byte{0}, nop); !errors.As(err, &me) {
		t.Fatalf("choke with a payload: %v", err)
	}

	// A hash request of the wrong length.
	p = Parser{}
	if err := p.Feed([]byte{0, 0, 0, 3, byte(MsgHashRequest), 0, 0}, nop); !errors.As(err, &me) {
		t.Fatalf("hash request: %v", err)
	}

	// A message over the buffer kept, in parts: the buffer is let go.
	big := AppendMessage(nil, &Message{Type: MsgPiece, Data: make([]byte, keepBuf+100)})
	p = Parser{}
	got := 0
	count := func(m *Message) error { got = len(m.Data); return nil }
	if err := p.Feed(big[:10], count); err != nil {
		t.Fatal(err)
	}
	if err := p.Feed(big[10:], count); err != nil {
		t.Fatal(err)
	}
	if got != keepBuf+100 || p.buf != nil {
		t.Fatalf("got %d, buffer kept %d", got, cap(p.buf))
	}
}

func TestMetadataEdges(t *testing.T) {
	if _, ok := MetadataPiece([]byte("x"), -1); ok {
		t.Fatal("piece -1")
	}
	info := []byte("d4:name1:xe")
	a, err := NewMetadataAssembler(len(info), 0)
	if err != nil {
		t.Fatal(err)
	}
	if a.Size() != len(info) || a.Have(0) || len(a.Missing(nil)) != 1 {
		t.Fatal("fresh assembler")
	}
	if _, err := a.Info(metainfo.InfoHash{1}, metainfo.InfoHashV2{}); err == nil {
		t.Fatal("incomplete")
	}
	if err := a.Add(&MetadataMessage{Type: MetadataReject}); !errors.Is(err, ErrMetadataPiece) {
		t.Fatalf("reject: %v", err)
	}
	if err := a.Add(&MetadataMessage{Type: MetadataData, Data: info}); err != nil || !a.Have(0) {
		t.Fatal(err)
	}
	if _, err := a.Info(metainfo.InfoHash{}, metainfo.InfoHashV2{}); err == nil {
		t.Fatal("no hash to check")
	}
	if _, err := a.Info(metainfo.InfoHash{}, metainfo.InfoHashV2{1}); !errors.Is(err, ErrMetadataHash) || a.Complete() {
		t.Fatalf("v2 mismatch: %v", err)
	}
}

func TestPexEdges(t *testing.T) {
	for _, w := range []pexWire{
		{Added: []byte{1}},
		{Added6: []byte{1, 2, 3}},
		{Dropped: []byte{1}},
		{Dropped6: []byte{1}},
	} {
		b, err := bencode.Marshal(&w)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParsePex(b); !errors.Is(err, ErrPex) {
			t.Fatalf("%+v: %v", w, err)
		}
	}

	v4 := func(i int) netip.AddrPort {
		return netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), 6881)
	}
	var cur []PexPeer
	for i := range PexMaxPeers + 10 {
		cur = append(cur, PexPeer{Addr: v4(i)})
	}
	for i := range 2 {
		cur = append(cur, PexPeer{Addr: netip.AddrPortFrom(netip.AddrFrom16([16]byte{0x20, 1, 15: byte(i)}), 6881)})
	}
	var s PexState
	now := time.Unix(1000, 0)
	p, ok := s.Next(now, cur)
	if !ok || len(p.Added) != PexMaxPeers+2 {
		t.Fatalf("first: %v %d", ok, len(p.Added))
	}
	now = now.Add(PexInterval)
	if p, ok = s.Next(now, cur); !ok || len(p.Added) != 10 {
		t.Fatalf("rest: %v %d", ok, len(p.Added))
	}
	now = now.Add(PexInterval)
	if p, ok = s.Next(now, nil); !ok || len(p.Dropped) != PexMaxPeers+2 {
		t.Fatalf("dropped: %v %d", ok, len(p.Dropped))
	}

	var r PexState
	in := &Pex{}
	for i := range PexMaxPeers + 5 {
		in.Added = append(in.Added, PexPeer{Addr: v4(i)})
		in.Dropped = append(in.Dropped, v4(1000+i))
	}
	in.Added = append(in.Added, cur[len(cur)-1])
	if !r.Received(now, in) || len(in.Added) != PexMaxPeers+1 || len(in.Dropped) != PexMaxPeers {
		t.Fatalf("received %d %d", len(in.Added), len(in.Dropped))
	}
}
