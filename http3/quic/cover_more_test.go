package quic

import (
	"errors"
	"testing"
	"time"
)

// A token cache that is nil holds no token.
func TestCmNilTokenCacheLen(t *testing.T) {
	var cache *TokenCache
	if n := cache.Len(); n != 0 {
		t.Fatalf("a nil cache holds %d tokens", n)
	}
}

// A packet numbered before the last one queued is a bug of the sender's,
// which panics rather than lose track of what is in flight.
func TestCmSentQueueOutOfOrder(t *testing.T) {
	var q sentQueue
	q.push(&sentPacket{pn: 5})
	defer func() {
		if recover() == nil {
			t.Fatal("a packet number out of order was taken")
		}
	}()
	q.push(&sentPacket{pn: 3})
}

// A send buffer whose size says it holds more than its pieces do has
// nothing new to send rather than run past its pieces.
func TestCmSendBufferPastPieces(t *testing.T) {
	b := sendBuffer{size: 10}
	if off, data := b.popNew(4); off != 0 || data != nil {
		t.Fatalf("%d %q past the pieces", off, data)
	}
}

// Acknowledgements wait for the delay the peer asked for with
// ACK_FREQUENCY, once it has asked, and for this side's own before.
func TestCmAckDelayAsked(t *testing.T) {
	c := &Conn{}
	c.local.maxAckDelay = 25 * time.Millisecond
	if d := c.ackDelay(); d != 25*time.Millisecond {
		t.Fatalf("delay %v before the peer asked", d)
	}
	c.ackFreq = ackFrequency{valid: true, maxDelay: 7 * time.Millisecond}
	if d := c.ackDelay(); d != 7*time.Millisecond {
		t.Fatalf("delay %v, want the 7ms the peer asked for", d)
	}
}

// Handshake data that arrives in more pieces than the connection keeps
// ends it with CRYPTO_BUFFER_EXCEEDED.
func TestCmCryptoInTooManyPieces(t *testing.T) {
	c := frameConn(t)
	c.mu.Lock()
	defer c.mu.Unlock()
	base := c.spaces[spaceHandshake].cryptoRecv.offset
	limit := recvSegmentLimit(maxCryptoBuffer)
	var err error
	for i := 0; i <= limit && err == nil; i++ {
		err = c.feedCrypto(spaceHandshake, base+2+2*uint64(i), []byte{0})
	}
	var te *TransportError
	if !errors.As(err, &te) || te.Code != errCryptoBufferExceeds {
		t.Fatalf("after %d pieces: %v, want CRYPTO_BUFFER_EXCEEDED", limit+1, err)
	}
}

// A datagram buffer with no room for a packet's header sends nothing.
func TestCmNoRoomForHeader(t *testing.T) {
	c := frameConn(t)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.addressValidated, c.pathValidated = true, true
	c.spaces[spaceApp].ackNow = true
	out := make([]byte, 0, 4)
	if got := c.appendDatagram(out, time.Now()); len(got) != 0 {
		t.Fatalf("sent %d bytes in a buffer of 4", len(got))
	}
}

// A lost STREAM_DATA_BLOCKED that still reports the stream's limit is sent
// again, which makes the stream have something to send.
func TestCmStreamDataBlockedLost(t *testing.T) {
	c := frameConn(t)
	s, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s.sendMax = 5
	s.blocked = blockedReport{at: 5, reported: true}
	s.onBlockedLost(5)
	if !s.blocked.pending {
		t.Fatal("the lost STREAM_DATA_BLOCKED is not sent again")
	}
}

// cmPanicClose is a Handler whose OnClose panics.
type cmPanicClose struct{ Handler }

func (cmPanicClose) OnClose(*Conn, error) { panic("test panic in OnClose") }

// A goroutine of the connection's own that panics without its lock closes
// the connection, taking the lock to do so; a handler that panics as it is
// told of the close is logged, not let take the process down.
func TestCmRecoverOwnUnlocked(t *testing.T) {
	c := frameConn(t)
	c.mu.Lock()
	c.handler = cmPanicClose{c.handler}
	c.mu.Unlock()
	func() {
		locked := false
		defer c.recoverOwn(&locked)
		panic("test panic")
	}()
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if !closed {
		t.Fatal("the connection outlived the panic")
	}
}
