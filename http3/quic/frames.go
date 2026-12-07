package quic

import (
	"bytes"
	"slices"
	"time"
)

// Frame types (RFC 9000 section 19).
const (
	framePadding            = 0x00
	framePing               = 0x01
	frameAck                = 0x02
	frameAckECN             = 0x03
	frameResetStream        = 0x04
	frameStopSending        = 0x05
	frameCrypto             = 0x06
	frameNewToken           = 0x07
	frameStream             = 0x08 // to 0x0f
	frameMaxData            = 0x10
	frameMaxStreamData      = 0x11
	frameMaxStreamsBidi     = 0x12
	frameMaxStreamsUni      = 0x13
	frameDataBlocked        = 0x14
	frameStreamDataBlocked  = 0x15
	frameStreamsBlockedBidi = 0x16
	frameStreamsBlockedUni  = 0x17
	frameNewConnectionID    = 0x18
	frameRetireConnectionID = 0x19
	framePathChallenge      = 0x1a
	framePathResponse       = 0x1b
	frameConnectionClose    = 0x1c
	frameConnectionCloseApp = 0x1d
	frameHandshakeDone      = 0x1e
	// frameAckFrequency and frameImmediateAck are the ACK_FREQUENCY
	// extension's (draft-ietf-quic-ack-frequency sections 4 and 5). They
	// are allowed in 1-RTT packets only.
	frameAckFrequency = 0xaf
	frameImmediateAck = 0x1f
)

func (p *sentPacket) add(f sentFrame) {
	if n := len(p.frames); n == cap(p.frames) && n < maxPooledFrames {
		// Past the record's inline room: an array from framesPool, which
		// releaseSent gives back.
		a := framesPool.Get().(*[maxPooledFrames]sentFrame)
		p.frames = append(a[:0], p.frames...)
	}
	p.frames = append(p.frames, f)
	p.ackEliciting = true
	if f.stream != nil {
		f.stream.sentRefs++
	}
}

func appendStopSending(b []byte, id, code uint64) []byte {
	b = append(b, frameStopSending)
	b = AppendVarint(b, id)
	return AppendVarint(b, code)
}

func appendMaxStreamData(b []byte, id, max uint64) []byte {
	b = append(b, frameMaxStreamData)
	b = AppendVarint(b, id)
	return AppendVarint(b, max)
}

func appendStreamDataBlocked(b []byte, id, at uint64) []byte {
	b = append(b, frameStreamDataBlocked)
	b = AppendVarint(b, id)
	return AppendVarint(b, at)
}

func appendResetStream(b []byte, id, code, finalSize uint64) []byte {
	b = append(b, frameResetStream)
	b = AppendVarint(b, id)
	b = AppendVarint(b, code)
	return AppendVarint(b, finalSize)
}

// appendConnectionClose appends a CONNECTION_CLOSE frame for err. An
// application close outside 1-RTT packets would tell an unauthenticated
// observer what the application said, so it goes as a transport close with
// APPLICATION_ERROR instead (RFC 9000 section 10.2.3).
func appendConnectionClose(b []byte, err error, oneRTT bool) []byte {
	switch e := err.(type) {
	case *ApplicationError:
		if oneRTT {
			b = append(b, frameConnectionCloseApp)
			b = AppendVarint(b, e.Code)
			b = AppendVarint(b, uint64(len(e.Reason)))
			return append(b, e.Reason...)
		}
		b = append(b, frameConnectionClose)
		b = AppendVarint(b, errApplication)
		b = AppendVarint(b, 0)
		return AppendVarint(b, 0)
	case *TransportError:
		b = append(b, frameConnectionClose)
		b = AppendVarint(b, e.Code)
		b = AppendVarint(b, 0)
		reason := e.Reason
		if len(reason) > 256 {
			reason = reason[:256]
		}
		b = AppendVarint(b, uint64(len(reason)))
		return append(b, reason...)
	}
	b = append(b, frameConnectionClose)
	b = AppendVarint(b, errInternal)
	b = AppendVarint(b, 0)
	return AppendVarint(b, 0)
}

// appendAck appends an ACK frame for what the space has received.
func (c *Conn) appendAck(b []byte, s *pnSpace, now time.Time) []byte {
	r := s.recv
	largest := r[len(r)-1]
	var delay uint64
	if s == &c.spaces[spaceApp] {
		delay = uint64(now.Sub(s.largestRecvTime).Microseconds()) >> c.local.ackDelayExponent
	}
	b = append(b, frameAck)
	b = AppendVarint(b, largest.hi)
	b = AppendVarint(b, delay)
	b = AppendVarint(b, uint64(len(r)-1))
	b = AppendVarint(b, largest.hi-largest.lo)
	prev := largest.lo
	for i := len(r) - 2; i >= 0; i-- {
		b = AppendVarint(b, prev-r[i].hi-2)
		b = AppendVarint(b, r[i].hi-r[i].lo)
		prev = r[i].lo
	}
	return b
}

// handleFrames processes a packet's frames, reporting whether any of them
// asks for an acknowledgement.
func (c *Conn) handleFrames(space int, payload []byte, now time.Time) (bool, error) {
	if len(payload) == 0 {
		return false, transportErr(errProtocolViolation, "packet without frames")
	}
	r := reader{b: payload}
	ackEliciting := false
	c.nonProbing = false
	// pinged says the packet has a PING, or a frame that raises or reports
	// no limit (see flood.go), and asked that it has another frame that
	// elicits an acknowledgement; dataRaised that MAX_DATA let more be sent,
	// which the streams waiting for it learn of once, after the last.
	pinged, asked, dataRaised := false, false, false
	// cryptoNew says the packet carried handshake data not received before.
	cryptoNew := false
	// acks counts the packet's ACK frames.
	acks := 0
	c.ackedNew = false
	for len(r.b) > 0 && !c.closed {
		typ := r.varint()
		if r.bad {
			return false, transportErr(errFrameEncoding, "truncated frame type")
		}
		switch typ {
		case framePadding, framePathChallenge, framePathResponse, frameNewConnectionID:
		default:
			c.nonProbing = true
		}
		// eliciting says the frame elicits an acknowledgement, and asking
		// that it asks for more than that.
		eliciting := typ != framePadding && typ != frameAck && typ != frameAckECN &&
			typ != frameConnectionClose && typ != frameConnectionCloseApp
		ackEliciting = ackEliciting || eliciting
		asking := eliciting && typ != framePing
		// Initial and Handshake packets carry only the handshake itself.
		if space != spaceApp {
			switch typ {
			case framePadding, framePing, frameAck, frameAckECN, frameCrypto, frameConnectionClose:
			default:
				return false, &TransportError{Code: errProtocolViolation, Reason: "frame not allowed in handshake packets"}
			}
		}
		if c.curEarly {
			// 0-RTT packets carry no acknowledgements, handshake data, or
			// frames that answer the server (RFC 9000 section 12.4), nor
			// the acknowledgement frequency extension, whose negotiation
			// is not remembered (draft-ietf-quic-ack-frequency section 3).
			switch typ {
			case frameAck, frameAckECN, frameCrypto, frameNewToken, framePathResponse, frameRetireConnectionID, frameHandshakeDone,
				frameAckFrequency, frameImmediateAck:
				return false, &TransportError{Code: errProtocolViolation, Reason: "frame not allowed in 0-RTT packets"}
			}
		}
		var err error
		switch {
		case typ == framePadding:
			for len(r.b) > 0 && r.b[0] == 0 {
				r.b = r.b[1:]
			}
		case typ == framePing:
			pinged = true
		case typ == frameAck || typ == frameAckECN:
			// Each ACK frame goes through the slots of the packets in
			// flight that its ranges span, the ones acknowledged before
			// included. A sender has one to a packet; one that packs a
			// datagram with them, saying the same over and over, asks for
			// that work again and again, and each after the first counts
			// as a glitch.
			if acks++; acks > 1 {
				if err = c.glitch(); err != nil {
					break
				}
			}
			err = c.handleAckFrame(space, &r, typ == frameAckECN, now)
		case typ == frameResetStream:
			id, code, size := r.varint(), r.varint(), r.varint()
			if r.bad {
				break
			}
			s, e := c.peerStream(id, true)
			if e != nil || s == nil {
				err = e
				break
			}
			err = s.onResetStream(code, size)
		case typ == frameStopSending:
			id, code := r.varint(), r.varint()
			if r.bad {
				break
			}
			s, e := c.peerStream(id, false)
			if e != nil || s == nil {
				err = e
				break
			}
			err = s.onStopSending(code)
		case typ == frameCrypto:
			off := r.varint()
			data := r.bytes(r.varint())
			if r.bad {
				break
			}
			cryptoNew = cryptoNew || off+uint64(len(data)) > c.spaces[space].cryptoRecv.offset
			err = c.handleCrypto(space, off, data)
		case typ == frameNewToken:
			token := r.bytes(r.varint())
			if !c.isClient {
				err = transportErr(errProtocolViolation, "NEW_TOKEN from a client")
			} else if !r.bad && len(token) == 0 {
				err = transportErr(errFrameEncoding, "empty NEW_TOKEN")
			} else if !r.bad && !c.config.DisableNewTokens {
				// The token goes back with the first Initial of a later
				// connection from this address, which saves the Retry it
				// would otherwise be asked for (RFC 9000 section 8.1.3).
				c.config.TokenCache.remember(c.remote, token, now)
			}
		case typ >= frameStream && typ <= frameStream|7:
			id := r.varint()
			var off uint64
			if typ&0x04 != 0 {
				off = r.varint()
			}
			var data []byte
			if typ&0x02 != 0 {
				data = r.bytes(r.varint())
			} else {
				data = r.b
				r.b = nil
			}
			if r.bad {
				break
			}
			s, e := c.peerStream(id, true)
			if e != nil || s == nil {
				err = e
				break
			}
			if c.curEarly {
				s.early.Store(true)
			}
			if len(data) == 0 && typ&0x01 == 0 {
				if err = c.glitch(); err != nil {
					break
				}
			}
			err = s.onStreamFrame(off, data, typ&0x01 != 0)
			if s.recvFin < 0 && (isBidi(id) || len(data) >= minBulkFrame) {
				// Data of a stream still arriving: no answer the handler
				// writes goes with its acknowledgement (see flush).
				c.rxPartial = true
			}
		case typ == frameMaxData:
			if max := r.varint(); max > c.peerMaxData {
				c.peerMaxData = max
				dataRaised = true
			} else {
				asking = false
			}
		case typ == frameMaxStreamData:
			id, max := r.varint(), r.varint()
			if r.bad {
				break
			}
			s, e := c.peerStream(id, false)
			if e != nil || s == nil {
				err = e
				break
			}
			if max > s.sendMax {
				s.sendMax = max
				c.queueStream(s)
			} else if !s.reset && !s.finQueued {
				asking = false
			}
		case typ == frameMaxStreamsBidi || typ == frameMaxStreamsUni:
			max := r.varint()
			if max > 1<<60 {
				err = transportErr(errFrameEncoding, "MAX_STREAMS too large")
				break
			}
			limit := &c.peerMaxBidi
			if typ == frameMaxStreamsUni {
				limit = &c.peerMaxUni
			}
			if max > *limit {
				*limit = max
				c.events = append(c.events, event{kind: evStreamsAvailable})
			} else {
				asking = false
			}
		case typ == frameDataBlocked:
			if at := r.varint(); !r.bad {
				asking, err = c.blockedAt(&c.dataBlockedAt, at, c.recvMaxData)
			}
		case typ == frameStreamDataBlocked:
			id, at := r.varint(), r.varint()
			if r.bad {
				break
			}
			s, e := c.peerStream(id, true)
			if e != nil || s == nil {
				err = e
				break
			}
			asking, err = c.blockedAt(&s.blockedAt, at, s.recvMax)
		case typ == frameStreamsBlockedBidi || typ == frameStreamsBlockedUni:
			at := r.varint()
			if r.bad {
				break
			}
			if typ == frameStreamsBlockedBidi {
				asking, err = c.blockedAt(&c.streamsBlockedAt[0], at, c.maxBidi)
			} else {
				asking, err = c.blockedAt(&c.streamsBlockedAt[1], at, c.maxUni)
			}
		case typ == frameAckFrequency:
			err = c.handleAckFrequency(&r)
		case typ == frameImmediateAck:
			// The peer wants the acknowledgement now rather than at the end
			// of the delay it asked for (draft-ietf-quic-ack-frequency
			// section 5).
			c.spaces[spaceApp].ackNow = true
		case typ == frameNewConnectionID:
			err = c.handleNewConnectionID(&r)
		case typ == frameRetireConnectionID:
			if seq := r.varint(); !r.bad {
				err = c.handleRetireCID(seq, c.rxDCID)
			}
		case typ == framePathChallenge:
			if data := r.bytes(8); !r.bad {
				c.queuePathResponse([8]byte(data))
				err = c.glitch()
			}
		case typ == framePathResponse:
			// A response on any path validates the path it answers (RFC
			// 9000 section 8.2.3).
			if data := r.bytes(8); !r.bad && !c.pathValidated && [8]byte(data) == c.challenge {
				c.pathValidLocked()
			}
		case typ == frameConnectionClose || typ == frameConnectionCloseApp:
			code := r.varint()
			if typ == frameConnectionClose {
				r.varint()
			}
			reason := r.bytes(r.varint())
			if r.bad {
				break
			}
			// The peer is closing, and this side drains: it sends nothing
			// more, but keeps its paths for a while, so that what the peer
			// still has in flight is taken in silence rather than answered
			// with a stateless reset, or taken for a new connection (RFC
			// 9000 section 10.2.2).
			c.closingUntil = now.Add(c.closingPeriod())
			if typ == frameConnectionClose {
				c.terminateLocked(&TransportError{Code: code, Reason: string(reason), Remote: true})
			} else {
				c.terminateLocked(&ApplicationError{Code: code, Reason: string(reason), Remote: true})
			}
		case typ == frameHandshakeDone:
			if !c.isClient {
				err = transportErr(errProtocolViolation, "HANDSHAKE_DONE from a client")
				break
			}
			c.confirmHandshake()
		default:
			err = transportErr(errFrameEncoding, "unknown frame type")
		}
		if err != nil {
			return false, err
		}
		if r.bad {
			return false, transportErr(errFrameEncoding, "malformed frame")
		}
		if eliciting && !asking {
			// A limit that raises nothing, or a BLOCKED frame that reports
			// nothing new, is a PING.
			pinged = true
		}
		asked = asked || asking
	}
	if dataRaised {
		c.eachStream(func(s *Stream) bool {
			if s.sendable() {
				c.queueStream(s)
			}
			return true
		})
	}
	if space == spaceInitial && !c.isClient && ackEliciting && !cryptoNew && !c.closed {
		c.speedUpHandshakeLocked()
	}
	if pinged && !asked && !c.ackedNew && !c.closed {
		// A PING alone asks for an acknowledgement and nothing else, and so
		// does a limit that raises nothing, or a BLOCKED frame that repeats
		// what the peer said before.
		if err := c.glitch(); err != nil {
			return false, err
		}
	}
	return ackEliciting, nil
}

func (c *Conn) handleAckFrame(space int, r *reader, ecn bool, now time.Time) error {
	largest := r.varint()
	delay := r.varint()
	count := r.varint()
	first := r.varint()
	if r.bad || first > largest || count > 1<<16 {
		return transportErr(errFrameEncoding, "malformed ACK")
	}
	// Most acknowledgements have a range or two, which fit on the stack.
	var few [4]pnRange
	ranges := few[:0]
	ranges = append(ranges, pnRange{largest - first, largest})
	smallest := largest - first
	for i := uint64(0); i < count; i++ {
		gap, length := r.varint(), r.varint()
		if r.bad || smallest < gap+2 || smallest-gap-2 < length {
			return transportErr(errFrameEncoding, "malformed ACK")
		}
		hi := smallest - gap - 2
		smallest = hi - length
		ranges = append(ranges, pnRange{smallest, hi})
	}
	if ecn {
		r.varint()
		r.varint()
		r.varint()
	}
	if r.bad {
		return transportErr(errFrameEncoding, "malformed ACK")
	}
	exp := uint64(3)
	if c.peerParams != nil {
		exp = c.peerParams.ackDelayExponent
	}
	return c.onAckReceived(space, ranges, scaledAckDelay(delay, exp), now)
}

// scaledAckDelay is an ACK frame's ack_delay field scaled by the peer's
// ack_delay_exponent (RFC 9000 section 19.3), saturating at maxRTT: the
// field is any varint, and shifted and scaled to nanoseconds it would
// overflow a Duration, to a negative delay or a wrapped one. No delay above
// an RTT sample's ceiling can matter, since it is subtracted only from a
// sample larger than it.
func scaledAckDelay(delay, exp uint64) time.Duration {
	const limit = uint64(maxRTT / time.Microsecond)
	if exp >= 64 || delay > limit>>exp {
		return maxRTT
	}
	return time.Duration(delay<<exp) * time.Microsecond
}

// handleAckFrequency takes the peer's request for how often this side
// acknowledges (draft-ietf-quic-ack-frequency section 4): an acknowledgement
// after its threshold of ack-eliciting packets, or its maximum delay, and
// how much reordering it tolerates before one is due at once. A request
// older than the last one taken is ignored, since the frames may arrive out
// of order.
func (c *Conn) handleAckFrequency(r *reader) error {
	seq, threshold, delay, reordering := r.varint(), r.varint(), r.varint(), r.varint()
	if r.bad {
		return transportErr(errFrameEncoding, "malformed ACK_FREQUENCY")
	}
	if c.ackFreq.valid && seq <= c.ackFreq.seq {
		return nil
	}
	// The requested delay is in microseconds, and must be a value
	// max_ack_delay could take, and no smaller than the min_ack_delay this
	// side advertised (section 4).
	if delay >= uint64((1<<14)*time.Millisecond/time.Microsecond) || time.Duration(delay)*time.Microsecond < c.local.minAckDelay {
		return transportErr(errProtocolViolation, "ACK_FREQUENCY with an invalid max ack delay")
	}
	c.ackFreq = ackFrequency{valid: true, seq: seq, threshold: threshold,
		maxDelay: time.Duration(delay) * time.Microsecond, reordering: reordering}
	return nil
}

// maxPathResponses bounds the PATH_RESPONSE frames waiting to be sent.
const maxPathResponses = 4

// queuePathResponse queues the answer to a PATH_CHALLENGE. Only the most
// recent challenges are answered: an endpoint need not answer every one
// (RFC 9000 section 8.2.2), and a peer sending them faster than they go out
// must not be able to make the queue grow without bound.
func (c *Conn) queuePathResponse(data [8]byte) {
	if len(c.pathResponses) >= maxPathResponses {
		n := copy(c.pathResponses, c.pathResponses[len(c.pathResponses)-maxPathResponses+1:])
		c.pathResponses = c.pathResponses[:n]
	}
	c.pathResponses = append(c.pathResponses, data)
}

// handleNewConnectionID keeps connection IDs the peer offers, and moves to a
// new one when it retires the one in use.
func (c *Conn) handleNewConnectionID(r *reader) error {
	seq, retirePrior := r.varint(), r.varint()
	n := r.byte()
	cid := r.bytes(uint64(n))
	token := r.bytes(statelessResetTokenLen)
	if r.bad {
		return nil
	}
	if n == 0 || n > maxCIDLen || retirePrior > seq {
		return transportErr(errFrameEncoding, "malformed NEW_CONNECTION_ID")
	}
	if len(c.dcid) == 0 {
		return transportErr(errProtocolViolation, "NEW_CONNECTION_ID with a zero-length connection ID")
	}
	if seq < c.retiredPrior {
		// One retired before is retired again, as it may be by now, but
		// queued once however often it is offered.
		if !slices.Contains(c.retireCIDs, seq) {
			c.retireCIDs = append(c.retireCIDs, seq)
		}
		if err := c.glitch(); err != nil {
			return err
		}
		return c.retireQueued()
	}
	if old, ok := c.peerCIDs[seq]; ok {
		if !bytes.Equal(old.cid, cid) {
			return transportErr(errProtocolViolation, "connection ID sequence number reused")
		}
		return nil
	}
	c.peerCIDs[seq] = peerCID{cid: bytes.Clone(cid), token: bytes.Clone(token)}
	if retirePrior > c.retiredPrior {
		c.retiredPrior = retirePrior
		for s := range c.peerCIDs {
			if s < retirePrior {
				delete(c.peerCIDs, s)
				c.retireCIDs = append(c.retireCIDs, s)
			}
		}
		if c.dcidSeq < retirePrior {
			// Move to the lowest connection ID still in force.
			next := ^uint64(0)
			for s := range c.peerCIDs {
				next = min(next, s)
			}
			if next != ^uint64(0) {
				c.dcidSeq = next
				c.dcid = c.peerCIDs[next].cid
				c.peerResetToken = c.peerCIDs[next].token
			}
		}
	}
	if uint64(len(c.peerCIDs)) > c.local.activeCIDLimit {
		return transportErr(errConnectionIDLimit, "too many connection IDs")
	}
	return c.retireQueued()
}

// retireQueued reports the error to close the connection with once more
// RETIRE_CONNECTION_ID frames wait to be sent than a peer that retires its
// IDs in good faith makes queue: a few times what it may have active, and no
// fewer than 16. One retiring them faster than this side may send the frames,
// which it can hold back by not acknowledging, would otherwise queue them
// without end (CVE-2024-22189 in quic-go). Callers hold c.mu.
func (c *Conn) retireQueued() error {
	if len(c.retireCIDs) > int(max(4*min(c.local.activeCIDLimit, 1<<10), 16)) {
		return transportErr(errConnectionIDLimit, "too many connection IDs to retire")
	}
	return nil
}
