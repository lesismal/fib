package quic

import (
	"testing"
	"time"
)

// A probe timeout part that is zero, as the peer's max_ack_delay may be
// (RFC 9000 section 18.2 allows 0), stays zero however often it is backed
// off: saturating it at maxPTOBackoff would add ten minutes to the
// 1-RTT probe timeout of a peer that acknowledges at once.
func TestPTOBackoffOfNothing(t *testing.T) {
	for _, n := range []int{0, 1, 40, 63, 64, 1000} {
		if got := ptoBackoff(0, n); got != 0 {
			t.Fatalf("0 backed off %d times: %v", n, got)
		}
		if got := ptoBackoff(-time.Millisecond, n); got != -time.Millisecond {
			t.Fatalf("-1ms backed off %d times: %v", n, got)
		}
	}
}
