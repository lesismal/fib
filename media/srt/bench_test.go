package srt

import (
	"testing"
	"time"
)

// BenchmarkWrite measures what one 1316-byte packet costs a sender: the
// header and its sequence, the payload's copy, the crypto XOR when the
// connection has a passphrase, and the Output that hands it to the socket.
// The send queue is drained each iteration, as acknowledgements drain it, so
// that the buffer full case is out of the way and the packet's buffer goes
// back to the pool.
func BenchmarkWrite(b *testing.B) {
	now := time.Now()
	c, err := NewCaller(Config{FlowWindow: 8192, SendBufferPackets: 8192, Output: func([]byte) {}}, now)
	if err != nil {
		b.Fatal(err)
	}
	c.state = StateConnected
	payload := make([]byte, 1316)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if err := c.Write(payload, now); err != nil {
			b.Fatal(err)
		}
		c.popSent(1)
	}
}
