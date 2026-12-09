package quic

import (
	"strings"
	"testing"
	"time"
)

// A packet can discard its own space: a server confirms the handshake when it
// reads the client's Finished and gives up its Handshake keys then (RFC 9001
// section 4.9.2), and the ACK frame that mvfst puts after it in the same
// packet then acknowledges Handshake packets that are gone. Their numbers
// mean nothing once the space is discarded, so the acknowledgement is ignored
// rather than read as one of packets never sent (RFC 9000 section 13.1),
// which closed the connection.
func TestAckAfterTheHandshakeSpaceIsDiscarded(t *testing.T) {
	c := frameConn(t)
	hs := &c.spaces[spaceHandshake]
	// The server sent its Handshake flight, and the client's Finished
	// confirmed the handshake as that packet's frames were read.
	now := time.Now()
	hs.sent.push(&sentPacket{pn: hs.nextPN, time: now, size: 100, inFlight: true, ackEliciting: true})
	hs.nextPN++
	hs.ackElicitingInFlight++
	c.discardSpace(spaceHandshake)
	if !hs.discarded {
		t.Fatal("the handshake space was not discarded")
	}
	// The ACK frame after the Finished in the same packet is ignored.
	if _, err := c.handleFrames(spaceHandshake, frame(frameAck, 0, 0, 0, 0), now); err != nil {
		t.Fatalf("acknowledgement in a discarded space: %v", err)
	}
	// In a space still in use the same acknowledgement is the violation it
	// is meant to be.
	app := &c.spaces[spaceApp]
	app.nextPN = 1
	if _, err := c.handleFrames(spaceApp, frame(frameAck, 1, 0, 0, 0), now); err == nil {
		t.Fatal("acknowledgement of an unsent packet accepted")
	} else if !strings.Contains(err.Error(), "unsent packet") {
		t.Fatalf("failed with %v, want acknowledgement of an unsent packet", err)
	}
}
