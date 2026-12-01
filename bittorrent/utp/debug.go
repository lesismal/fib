package utp

import (
	"fmt"

	"github.com/lesismal/fib/internal/debughook"
)

func init() {
	debughook.UTPConnState = func(v any) string {
		c, ok := v.(*Conn)
		if !ok || c == nil {
			return "not a *utp.Conn"
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		now := micros()
		ago := func(t int64) string {
			if t == 0 {
				return "-"
			}
			return fmt.Sprintf("%+dms", (t-now)/1000)
		}
		oldest := "none"
		if c.inflightPkts > 0 {
			seq := c.seqNr - uint16(c.inflightPkts)
			if p, ok := c.out.get(seq); ok {
				oldest = fmt.Sprintf("seq=%d tx=%d needResend=%v queued=%v sent=%s", p.seq, p.transmissions, p.needResend, p.queued, ago(p.sentAt))
			} else {
				oldest = fmt.Sprintf("seq=%d acked", seq)
			}
		}
		return fmt.Sprintf("utp{state=%v inflight=%d/%dB cwnd=%.0f ssthresh=%.0f slowStart=%v peerWnd=%d sbuf=%d resendNow=%d "+
			"rtt=%dms rttVar=%dms rto=%dms retransmitTimeout=%d rtoAt=%s tlpAt=%s timerAt=%s retransmits=%d dupAcks=%d lateAcks=%d "+
			"oldest{%s} ackNr=%d reorder=%d/%dB rbuf=%d lastRcvWin=%d ackDue=%v lastSent=%s lastHeard=%s stats=%+v}",
			c.state, c.inflightPkts, c.curWindow, c.cwnd, c.ssthresh, c.slowStart, c.peerWnd, c.sbufLen(), len(c.resendNow),
			c.rtt, c.rttVar, c.rto, c.retransmitTimeout, ago(c.rtoAt), ago(c.tlpAt), ago(c.timerAt), c.retransmits, c.dupAcks, c.lateAcks,
			oldest, c.ackNr, c.reorderCount, c.reorderBytes, c.rbufLen(), c.lastRcvWin, c.ackDue, ago(c.lastSent), ago(c.lastHeard), c.stats)
	}
}
