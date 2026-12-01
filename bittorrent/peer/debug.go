package peer

import (
	"fmt"
	"time"

	"github.com/lesismal/fib/internal/debughook"
)

func init() {
	debughook.PeerConnState = func(v any, trace bool) string {
		c, ok := v.(*Conn)
		if !ok || c == nil {
			return "not a *peer.Conn"
		}
		c.mu.Lock()
		s := fmt.Sprintf("conn{outstanding=%d congested=%v inRound=%v batch=%d out=%d closed=%v lastSend=%v ago lastRecv=%v ago}",
			len(c.outstanding), c.congested, c.inRound, c.batch, len(c.out), c.closed,
			time.Since(time.Unix(0, c.lastSend)).Round(time.Millisecond),
			time.Since(time.Unix(0, c.lastRecv.Load())).Round(time.Millisecond))
		tr := c.tr
		c.mu.Unlock()
		switch t := tr.(type) {
		case *fibTransport:
			if debughook.ConnState != nil {
				s += " fib{" + debughook.ConnState(t.fc) + "}"
			}
			if trace && debughook.ConnTrace != nil {
				s += "\n" + debughook.ConnTrace(t.fc)
			}
		case *netTransport:
			t.mu.Lock()
			s += fmt.Sprintf(" net{queued=%d bufs=%d waiters=%d held=%v closed=%v}", t.queued, len(t.queue), len(t.waiters), t.held, t.closed)
			t.mu.Unlock()
			if debughook.UTPConnState != nil {
				if st := debughook.UTPConnState(t.conn); st != "not a *utp.Conn" {
					s += " " + st
				}
			}
		}
		return s
	}
}
