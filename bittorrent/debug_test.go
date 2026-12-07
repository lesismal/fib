package bittorrent

import (
	"fmt"
	"os"
	"time"

	"github.com/lesismal/fib/internal/debughook"
)

// debugState describes the picker's and the peers' state, for tests: each
// peer's requests, upload queue and connection, down to the fib
// connection's queues (and, with BTDEBUG=trace, its last I/O steps).
func (t *Torrent) debugState() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := fmt.Sprintf("missing=%d endgame=%v checking=%v running=%v\n", t.missing, t.endgame, t.checking, t.running())
	for i, p := range t.partials {
		s += fmt.Sprintf(" partial %d done=%d/%d writing=%d busy=%v wait=%v prio=%d have=%v blocks=%v\n", i, p.done, len(p.blocks), p.writing, p.busy, p.waitHashes, t.pieces[i].prio, t.pieces[i].have, p.blocks)
	}
	s += fmt.Sprintf(" limits down{client=%d/%d torrent=%d/%d} up{client=%d/%d torrent=%d/%d} disk queued=%d\n",
		t.c.down.rate.Load(), t.c.down.tokensNow(), t.downLim.rate.Load(), t.downLim.tokensNow(),
		t.c.up.rate.Load(), t.c.up.tokensNow(), t.upLim.rate.Load(), t.upLim.tokensNow(), t.c.disk.queuedBytes())
	trace := os.Getenv("BTDEBUG") == "trace"
	for _, pc := range t.peers {
		n := 0
		if pc.bits != nil {
			n = pc.bits.Count()
		}
		s += fmt.Sprintf(" peer %v pending=%d %v choked=%v interested=%v snubbed=%v has=%d upq=%d pumping=%v down=%.0f/s up=%.0f/s\n   %s\n",
			pc.addr, len(pc.pending), pc.pending, pc.c.PeerChoking(), pc.c.AmInterested(), pc.snubbed, n, len(pc.upq), pc.pumping,
			pc.down.perSec, pc.up.perSec, debughook.PeerConnState(pc.c, trace))
	}
	// What the torrent waits on for peers: its candidates, and the dials
	// in flight.
	s += fmt.Sprintf(" candidates=%d halfOpen=%d dials=%d early=%d\n", len(t.pool), t.halfOpen, len(t.dials), len(t.early))
	for a, cand := range t.pool {
		s += fmt.Sprintf(" candidate %v connected=%v dialing=%v seed=%v fails=%d nextTry=%v\n",
			a, cand.connected, cand.dialing, cand.seed, cand.fails, time.Until(cand.nextTry).Round(time.Millisecond))
	}
	for _, att := range t.dials {
		s += fmt.Sprintf(" dial %v utp=%v enc=%d\n", att.cand.addr, att.utp, att.encIdx)
	}
	return s
}

func (l *limiter) tokensNow() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tokens
}
