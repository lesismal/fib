package bittorrent

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/lesismal/fib/bittorrent/peer"
)

// onExtended handles an extension message (BEP 10): the extended
// handshake, ut_metadata (BEP 9) and ut_pex (BEP 11).
func (t *Torrent) onExtended(pc *peerConn, m *peer.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if pc.closed {
		return
	}
	if m.ExtendedID == 0 {
		t.onExtHandshakeLocked(pc)
		return
	}
	switch pc.c.ExtensionName(m.ExtendedID) {
	case peer.ExtMetadata:
		mm, err := peer.ParseMetadataMessage(m.Data)
		if err != nil {
			go pc.c.CloseWithError(err)
			return
		}
		t.onMetadataLocked(pc, mm)
	case peer.ExtPex:
		if t.isPrivate() || t.c.cfg.DisablePEX {
			return
		}
		p, err := peer.ParsePex(m.Data)
		if err != nil || !pc.pex.Received(time.Now(), p) {
			return
		}
		var v1, v1utp []netip.AddrPort
		for _, a := range p.Added {
			if a.Flags&peer.PexUTP != 0 {
				v1utp = append(v1utp, a.Addr)
			} else {
				v1 = append(v1, a.Addr)
			}
		}
		t.addPeersLocked(SourcePEX, false, append(v1utp, v1...))
	}
}

func (t *Torrent) onExtHandshakeLocked(pc *peerConn) {
	h := pc.c.RemoteExtensions()
	if h == nil {
		return
	}
	if h.Port > 0 && h.Port < 65536 && !pc.listen.IsValid() {
		pc.listen = netip.AddrPortFrom(pc.addr.Addr(), uint16(h.Port))
		if t.c.banned(pc.addr, pc.listen) || t.c.refuses(pc.listen) {
			go pc.c.Close()
			return
		}
		if cand := t.pool[pc.listen]; cand != nil {
			cand.connected = true
			cand.conn = pc
		}
	}
	if h.UploadOnly != 0 && t.info != nil && t.missing == 0 && t.haveCount == len(t.pieces) {
		// Two seeds: nothing to trade.
		go pc.c.Close()
		return
	}
	if t.info == nil {
		t.startMetadataLocked(pc, h)
	}
}

// The fetch of the info dictionary (BEP 9) from peers that each say how
// large it is (metadata_size), which they may lie about, as they may about
// its pieces:
//
//   - The size assembled is the one most peers able to serve it name; it
//     changes when no peer naming it is left, and after a mismatch, so a
//     peer naming a false size neither holds the fetch up nor shuts out
//     those naming the true one.
//   - A piece is taken only from the peer it was asked of, so a peer can
//     neither overwrite what others sent nor send what was not asked.
//   - Who sent each piece is kept. When the whole does not hash to the
//     info hash, a peer that sent all of it is banned; when several did,
//     what each sent is recorded, every piece is fetched again from one
//     peer at a time, and once the dictionary is had, a peer whose piece
//     was not its piece is banned (as smart ban does for pieces).
//   - A request unanswered for metadataRetry is a strike against its
//     peer; at maxMetadataStrikes it is no longer asked.

const (
	// maxMetadataStrikes is how many ut_metadata requests a peer may
	// leave unanswered before it is no longer asked.
	maxMetadataStrikes = 3
	// maxMetadataRecords bounds the pieces of failed assemblies kept for
	// the ban of peers that sent wrong ones.
	maxMetadataRecords = 4096
)

// metaReq is a ut_metadata request in flight: whom it was sent to, and
// when.
type metaReq struct {
	pc *peerConn
	at time.Time
}

// metaKey is a piece of an info dictionary of a size.
type metaKey struct{ size, piece int }

// canServeMetadata reports pc a peer to ask for the info dictionary.
func (pc *peerConn) canServeMetadata() bool {
	return !pc.closed && !pc.noMetadata && pc.metaSize > 0 && pc.metaStrikes < maxMetadataStrikes
}

// startMetadataLocked notes the size of the info dictionary pc's extended
// handshake gives, and begins fetching it.
func (t *Torrent) startMetadataLocked(pc *peerConn, h *peer.ExtendedHandshake) {
	if h.ID(peer.ExtMetadata) == 0 || h.MetadataSize <= 0 || h.MetadataSize > peer.DefaultMaxMetadataSize ||
		pc.metaSize != 0 && pc.metaSize != h.MetadataSize {
		pc.noMetadata = true
		return
	}
	pc.metaSize = h.MetadataSize
	t.pickMetadataLocked()
	t.requestMetadataLocked(pc)
}

// pickMetadataLocked chooses the size of the info dictionary to assemble:
// the current one while a peer naming it can serve it, else the one most
// such peers name (the smaller of a tie).
func (t *Torrent) pickMetadataLocked() {
	if t.info != nil || t.metaDead {
		return
	}
	cur := 0
	if t.meta != nil {
		cur = t.meta.Size()
	}
	counts := map[int]int{}
	for _, pc := range t.peers {
		if pc.canServeMetadata() {
			if pc.metaSize == cur {
				return
			}
			counts[pc.metaSize]++
		}
	}
	best, n := 0, 0
	for size, k := range counts {
		if k > n || k == n && size < best {
			best, n = size, k
		}
	}
	if best == 0 {
		return
	}
	// best is some peer's metaSize, which was only kept once it passed the
	// bounds NewMetadataAssembler checks, so it cannot fail here.
	a, _ := peer.NewMetadataAssembler(best, 0)
	t.resetMetadataLocked(a)
}

// resetMetadataLocked starts the assembly over with a, nil for none.
func (t *Torrent) resetMetadataLocked(a *peer.MetadataAssembler) {
	t.meta = a
	clear(t.metaReqs)
	t.metaFrom = nil
	if a != nil {
		t.metaFrom = make([]blockRecord, a.Pieces())
	}
	t.metaSource = nil
}

// requestMetadataLocked asks pc for pieces of the info dictionary not
// asked of anyone.
func (t *Torrent) requestMetadataLocked(pc *peerConn) {
	if t.meta == nil || t.info != nil || !pc.canServeMetadata() || pc.metaSize != t.meta.Size() {
		return
	}
	if t.metaSingle {
		// After a mismatch of pieces from several peers, one peer sends
		// them all, so that the next mismatch names it.
		if s := t.metaSource; s == nil || !s.canServeMetadata() || s.metaSize != t.meta.Size() {
			t.meta.Reset()
			clear(t.metaReqs)
			clear(t.metaFrom)
			t.metaSource = pc
		} else if s != pc {
			return
		}
	}
	now := time.Now()
	sent := 0
	for _, i := range t.meta.Missing(nil) {
		if _, ok := t.metaReqs[i]; ok {
			continue
		}
		b := peer.AppendMetadataMessage(nil, &peer.MetadataMessage{Type: peer.MetadataRequest, Piece: i})
		if err := pc.c.SendExtended(peer.ExtMetadata, b); err != nil {
			t.noMetadataLocked(pc)
			return
		}
		t.metaReqs[i] = metaReq{pc: pc, at: now}
		if sent++; sent >= 4 {
			return
		}
	}
}

// noMetadataLocked stops asking pc for the info dictionary, and gives
// what was asked of it to others.
func (t *Torrent) noMetadataLocked(pc *peerConn) {
	pc.noMetadata = true
	t.dropMetadataReqsLocked(pc)
}

// dropMetadataReqsLocked forgets the ut_metadata requests sent to pc.
func (t *Torrent) dropMetadataReqsLocked(pc *peerConn) {
	for i, r := range t.metaReqs {
		if r.pc == pc {
			delete(t.metaReqs, i)
		}
	}
}

// tickMetadataLocked strikes the peers of requests unanswered for
// metadataRetry, once a tick each, so that their pieces are asked of
// others, and picks the size anew if no peer can serve this one.
func (t *Torrent) tickMetadataLocked(now time.Time) {
	if t.info != nil {
		return
	}
	for i, r := range t.metaReqs {
		if now.Sub(r.at) < metadataRetry {
			continue
		}
		delete(t.metaReqs, i)
		if !r.pc.metaStruck.Equal(now) {
			r.pc.metaStruck = now
			r.pc.metaStrikes++
		}
	}
	t.pickMetadataLocked()
}

func (t *Torrent) onMetadataLocked(pc *peerConn, mm *peer.MetadataMessage) {
	switch mm.Type {
	case peer.MetadataRequest:
		reply := &peer.MetadataMessage{Type: peer.MetadataReject, Piece: mm.Piece}
		// A peer that does not read what it asked for is not sent more:
		// while what waits to be sent is past MaxQueuedBytes, a
		// request is rejected, the reject no larger than the request.
		if t.info != nil && !pc.c.Backlogged() {
			if piece, ok := peer.MetadataPiece(t.infoBytes, mm.Piece); ok {
				reply = &peer.MetadataMessage{Type: peer.MetadataData, Piece: mm.Piece, TotalSize: len(t.infoBytes), Data: piece}
			}
		}
		_ = pc.c.SendExtended(peer.ExtMetadata, peer.AppendMetadataMessage(nil, reply))
	case peer.MetadataReject:
		t.noMetadataLocked(pc)
	case peer.MetadataData:
		if t.meta == nil || t.info != nil {
			return
		}
		if r, ok := t.metaReqs[mm.Piece]; !ok || r.pc != pc {
			// Not asked of this peer (or no longer): dropped, so that no
			// peer can overwrite what another sent.
			return
		}
		delete(t.metaReqs, mm.Piece)
		if err := t.meta.Add(mm); err != nil {
			t.noMetadataLocked(pc)
			return
		}
		t.metaFrom[mm.Piece] = blockRecord{from: banAddr(pc), sum: sha1.Sum(mm.Data)}
		if !t.meta.Complete() {
			t.requestMetadataLocked(pc)
			return
		}
		info, err := t.meta.Info(t.ih, t.ih2)
		if err != nil {
			if errors.Is(err, peer.ErrMetadataHash) {
				t.metadataMismatchLocked()
			} else {
				// It hashes to the info hash yet is no info dictionary:
				// no peer can send a better one.
				t.metaDead = true
				t.resetMetadataLocked(nil)
			}
			return
		}
		t.metadataBanLocked(info.Bytes())
		t.resetMetadataLocked(nil)
		if err := t.setInfoLocked(info); err != nil {
			return
		}
		// What the torrent added under one hash of a hybrid now also
		// answers to the other.
		t.c.server.RemoveTorrent(t.pt)
		t.pt = &peer.Torrent{InfoHash: t.ih, InfoHashV2: t.ih2, Handler: t}
		_ = t.c.server.AddTorrent(t.pt)
		for _, o := range t.peers {
			t.updateInterestLocked(o)
			if o.c.Extended() {
				_ = o.c.SendExtendedHandshake(t.extHandshakeLocked())
			}
		}
	}
}

// metadataMismatchLocked handles an info dictionary assembled that does
// not hash to the info hash: a peer that sent it all is banned; pieces of
// several peers are recorded, to be compared with the true ones, and
// fetched again from one peer at a time. The assembly starts over, its
// size chosen anew.
func (t *Torrent) metadataMismatchLocked() {
	size := t.meta.Size()
	only, one := t.metaFrom[0].from, true
	for _, f := range t.metaFrom[1:] {
		if f.from != only {
			one = false
		}
	}
	if one && only.IsValid() {
		for _, o := range t.peers {
			if banAddr(o) == only {
				t.noMetadataLocked(o)
			}
		}
		t.c.ban(only, errors.New("sent metadata that does not match the info hash"))
	} else {
		if t.metaRecords == nil {
			t.metaRecords = map[metaKey][]blockRecord{}
		}
		for i, f := range t.metaFrom {
			k := metaKey{size, i}
			recs, ok := t.metaRecords[k]
			if len(recs) >= 8 || !ok && len(t.metaRecords) >= maxMetadataRecords {
				continue
			}
			t.metaRecords[k] = append(recs, f)
		}
		t.metaSingle = true
	}
	t.resetMetadataLocked(nil)
	t.pickMetadataLocked()
	for _, o := range t.peers {
		t.requestMetadataLocked(o)
	}
}

// metadataBanLocked bans the peers that sent pieces of failed assemblies
// other than those of raw, the true info dictionary.
func (t *Torrent) metadataBanLocked(raw []byte) {
	for k, recs := range t.metaRecords {
		var good [20]byte
		piece, ok := peer.MetadataPiece(raw, k.piece)
		ok = ok && k.size == len(raw)
		if ok {
			good = sha1.Sum(piece)
		}
		for _, r := range recs {
			if !ok || r.sum != good {
				t.c.ban(r.from, fmt.Errorf("sent a bad piece %d of the metadata", k.piece))
			}
		}
	}
	t.metaRecords = nil
}

// sendPexLocked sends pc the peers connected since the last message, and
// those gone (BEP 11), at most once a minute.
func (t *Torrent) sendPexLocked(pc *peerConn, now time.Time) {
	if t.isPrivate() || t.c.cfg.DisablePEX {
		return
	}
	if h := pc.c.RemoteExtensions(); h == nil || h.ID(peer.ExtPex) == 0 {
		return
	}
	current := make([]peer.PexPeer, 0, len(t.peers))
	for _, o := range t.peers {
		if o == pc || !o.listen.IsValid() {
			continue
		}
		var f peer.PexFlags
		if o.c.Obfuscated() {
			f |= peer.PexEncryption
		}
		if o.seed {
			f |= peer.PexSeed
		}
		if o.utp {
			f |= peer.PexUTP
		}
		if o.outgoing {
			f |= peer.PexReachable
		}
		current = append(current, peer.PexPeer{Addr: o.listen, Flags: f})
	}
	msg, ok := pc.pex.Next(now, current)
	if !ok {
		return
	}
	b, err := msg.Marshal()
	if err == nil {
		_ = pc.c.SendExtended(peer.ExtPex, b)
	}
}
