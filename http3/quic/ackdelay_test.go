package quic

import (
	"errors"
	"testing"
	"time"
)

// craftedAckDelay is an ack_delay field, a valid varint, that shifted by the
// default exponent of 3 and scaled to nanoseconds overflows a Duration to a
// negative one.
const craftedAckDelay = 2305554778837542240

// ackFrameBody is an ACK frame, its type taken off, acknowledging largest
// alone with the given ack_delay field.
func ackFrameBody(largest, delay uint64) *reader {
	b := frame(0x02, largest, delay, 0, 0)
	return &reader{b: b[1:]}
}

// ackDelaySample sends two ack-eliciting packets on c's application space
// and acknowledges them, the first with no delay for the first RTT sample,
// the second with the ack_delay field given, through the frame parser.
// Callers hold c.mu.
func ackDelaySample(t *testing.T, c *Conn, delay uint64) {
	t.Helper()
	s := &c.spaces[spaceApp]
	now := time.Now()
	c.onPacketSent(spaceApp, &sentPacket{pn: s.nextPN, time: now.Add(-100 * time.Millisecond), size: 100, inFlight: true, ackEliciting: true})
	s.nextPN++
	if err := c.handleAckFrame(spaceApp, ackFrameBody(s.nextPN-1, 0), false, now); err != nil {
		t.Fatal(err)
	}
	c.onPacketSent(spaceApp, &sentPacket{pn: s.nextPN, time: now.Add(-50 * time.Millisecond), size: 100, inFlight: true, ackEliciting: true})
	s.nextPN++
	if err := c.handleAckFrame(spaceApp, ackFrameBody(s.nextPN-1, delay), false, now); err != nil {
		t.Fatal(err)
	}
}

// One ACK frame whose ack_delay overflows when scaled leaves the RTT
// estimates, the probe timeout and the deadlines worked out from them where
// the real round trips put them, before and after the handshake is
// confirmed, and the idle timeout still fires.
func TestAckDelayOverflowBounded(t *testing.T) {
	for _, confirmed := range []bool{true, false} {
		c := frameConn(t)
		checkAckDelayBounded(t, c, confirmed)
		c.onTimer()
		c.mu.Lock()
		closed, err := c.closed, c.closeErr
		c.mu.Unlock()
		if !closed || !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("confirmed %v: closed %v with %v, not by the idle timeout", confirmed, closed, err)
		}
	}
}

// checkAckDelayBounded takes the crafted ACK frame on c and checks the
// estimates and deadlines it leaves, then sets c's idle timeout to have
// passed. It holds c.mu while it runs, and lets it go however it returns,
// so that a failure does not leave the connection's cleanup waiting on it.
func checkAckDelayBounded(t *testing.T, c *Conn, confirmed bool) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handshakeConfirmed = confirmed
	ackDelaySample(t, c, craftedAckDelay)
	if c.rtt.smoothed <= 0 || c.rtt.smoothed > time.Second {
		t.Fatalf("confirmed %v: smoothed RTT %v after real samples of 100ms and 50ms", confirmed, c.rtt.smoothed)
	}
	if pto := c.rtt.pto(); pto <= 0 || pto > time.Second {
		t.Fatalf("confirmed %v: PTO %v", confirmed, pto)
	}
	lossAt, _ := c.ptoTimeSpace(time.Now())
	if d := time.Until(lossAt); d > 10*time.Second {
		t.Fatalf("confirmed %v: probe timeout %v away", confirmed, d)
	}
	if d := c.closingPeriod(); d <= 0 || d > c.idleTimeout {
		t.Fatalf("confirmed %v: closing period %v", confirmed, d)
	}
	// The idle timeout is the configured one, not pushed out by the
	// RTT, and fires once it has passed.
	c.idleTimeout = 100 * time.Millisecond
	c.lastActivity = time.Now()
	if d := c.idleDeadline().Sub(c.lastActivity); d > 10*time.Second {
		t.Fatalf("confirmed %v: idle deadline %v after the last activity", confirmed, d)
	}
	c.lastActivity = time.Now().Add(-time.Minute)
}

// Once the handshake is confirmed, an ack delay past the peer's
// max_ack_delay counts as max_ack_delay (RFC 9002 section 5.3).
func TestAckDelayClampedToMaxAckDelay(t *testing.T) {
	c := frameConn(t)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handshakeConfirmed = true
	c.peerParams.maxAckDelay = 25 * time.Millisecond
	s := &c.spaces[spaceApp]
	now := time.Now()
	c.onPacketSent(spaceApp, &sentPacket{pn: s.nextPN, time: now.Add(-10 * time.Millisecond), size: 100, inFlight: true, ackEliciting: true})
	s.nextPN++
	if err := c.handleAckFrame(spaceApp, ackFrameBody(s.nextPN-1, 0), false, now); err != nil {
		t.Fatal(err)
	}
	// 200ms of RTT, of which the peer says 1s was its delay: 25ms of it
	// is taken.
	c.onPacketSent(spaceApp, &sentPacket{pn: s.nextPN, time: now.Add(-200 * time.Millisecond), size: 100, inFlight: true, ackEliciting: true})
	s.nextPN++
	if err := c.handleAckFrame(spaceApp, ackFrameBody(s.nextPN-1, uint64(time.Second/time.Microsecond)>>3), false, now); err != nil {
		t.Fatal(err)
	}
	want := (7*10*time.Millisecond + 175*time.Millisecond) / 8
	if c.rtt.smoothed != want {
		t.Fatalf("smoothed RTT %v, want %v", c.rtt.smoothed, want)
	}
}

// The ack_delay field scaled saturates at maxRTT rather than overflowing.
func TestScaledAckDelay(t *testing.T) {
	for _, tc := range []struct {
		delay, exp uint64
		want       time.Duration
	}{
		{0, 3, 0},
		{1000, 3, 8 * time.Millisecond},
		{1000, 0, time.Millisecond},
		{craftedAckDelay, 3, maxRTT},
		{1<<62 - 1, 3, maxRTT},
		{1<<62 - 1, 20, maxRTT},
		{1, 63, maxRTT},
		{1, 64, maxRTT},
		{uint64(maxRTT/time.Microsecond) >> 3, 3, maxRTT},
		{uint64(maxRTT/time.Microsecond)>>3 + 1, 3, maxRTT},
	} {
		if got := scaledAckDelay(tc.delay, tc.exp); got != tc.want {
			t.Errorf("scaledAckDelay(%d, %d) = %v, want %v", tc.delay, tc.exp, got, tc.want)
		}
	}
}

// No sample or ack delay, however large or negative, takes the RTT
// estimates or the probe timeout out of range.
func TestRTTUpdateBounded(t *testing.T) {
	const huge = time.Duration(1<<63 - 1)
	for _, tc := range []struct{ latest, ackDelay time.Duration }{
		{huge, 0},
		{huge, huge},
		{huge, -huge},
		{50 * time.Millisecond, -huge},
		{50 * time.Millisecond, huge},
		{-time.Second, 0},
	} {
		r := newRTTStats()
		r.update(50*time.Millisecond, 0)
		for range 100 {
			r.update(tc.latest, tc.ackDelay)
		}
		if r.smoothed < 0 || r.smoothed > maxRTT || r.rttvar < 0 || r.rttvar > maxRTT || r.min < 0 || r.latest < 0 || r.latest > maxRTT {
			t.Fatalf("after %v, %v: %+v", tc.latest, tc.ackDelay, r)
		}
		if pto := r.pto(); pto <= 0 || pto > maxPTO {
			t.Fatalf("after %v, %v: PTO %v", tc.latest, tc.ackDelay, pto)
		}
	}
}

// A probe timeout backed off any number of times saturates.
func TestPTOBackoffSaturates(t *testing.T) {
	if got := ptoBackoff(time.Second, 3); got != 8*time.Second {
		t.Fatalf("1s backed off 3 times: %v", got)
	}
	for _, n := range []int{10, 40, 63, 64, 1000} {
		if got := ptoBackoff(maxPTO, n); got != maxPTOBackoff {
			t.Fatalf("%v backed off %d times: %v", maxPTO, n, got)
		}
	}
	c := frameConn(t)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ptoCount = 200
	c.idleTimeout = 0
	if d := c.closingPeriod(); d <= 0 || d > 3*maxPTOBackoff {
		t.Fatalf("closing period %v after 200 probe timeouts", d)
	}
	c.onPacketSent(spaceApp, &sentPacket{pn: c.spaces[spaceApp].nextPN, time: time.Now(), size: 100, inFlight: true, ackEliciting: true})
	c.spaces[spaceApp].nextPN++
	at, _ := c.ptoTimeSpace(time.Now())
	if d := time.Until(at); d <= 0 || d > 2*maxPTOBackoff {
		t.Fatalf("probe timeout %v away after 200 backoffs", d)
	}
}

// A max_idle_timeout past what a Duration holds saturates rather than
// wrapping.
func TestParamsMaxIdleTimeoutSaturates(t *testing.T) {
	b := appendParamVarint(nil, paramMaxIdleTimeout, 1<<62-1)
	p, err := parseParams(b, false)
	if err != nil {
		t.Fatal(err)
	}
	if p.maxIdleTimeout <= 0 {
		t.Fatalf("max_idle_timeout of 2^62-1 ms parsed as %v", p.maxIdleTimeout)
	}
}
