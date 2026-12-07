//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http3

import (
	"errors"
	stdhttp "net/http"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/lesismal/fib/http3/qpack"
	"github.com/lesismal/fib/http3/quic"
)

// What both sides of an HTTP/3 connection do alike: the control stream
// each opens with its SETTINGS, and the unidirectional streams the peer
// opens.

// peerStreams tracks the unidirectional streams the peer has opened, of
// which there may be one of each critical kind, and what its control stream
// has said.
type peerStreams struct {
	control, encoder, decoder bool
	// isClient is whether this side is the client, which decides what the
	// peer may send on its control stream.
	isClient bool
	// settings is whether the peer's SETTINGS have arrived, and
	// maxFieldSection what they allow a field section to weigh, once
	// fieldLimited says they set a limit; those two are read by whatever
	// goroutine sends a field section (see fieldsFit).
	settings        bool
	maxFieldSection atomic.Uint64
	fieldLimited    atomic.Bool
	// goneAway is whether a GOAWAY has arrived and with what identifier;
	// the peer may only lower it (RFC 9114 section 5.2).
	goneAway bool
	goAwayID uint64
	// maxPushID is the largest the peer has granted, which it may only
	// raise. Push is never enabled here, so it stays at zero.
	maxPushID uint64
	// onGoAway receives the peer's GOAWAY.
	onGoAway func(id uint64) error
	// qpack is the connection's QPACK dynamic table, both ways, or nil
	// when it is off, which is the default. It is set as the connection
	// opens its control stream, which may be on another goroutine than
	// the one the peer's streams are read on, and peerTable and
	// peerBlocked, the table and the blocked streams the peer's SETTINGS
	// allow, as they arrive: whichever comes second starts the encoder.
	qpack                  atomic.Pointer[dynamicQPACK]
	peerTable, peerBlocked atomic.Uint64
}

// dynamicQPACK is what a connection whose QPACK dynamic table is on keeps;
// see Config.QPACKTableCapacity. The decoder and its stream are used on the
// goroutine QUIC calls the connection's handler on, as everything the peer
// sends is; the encoder by whatever goroutine sends a field section.
type dynamicQPACK struct {
	dec *qpack.Decoder
	enc *qpack.Encoder
	// decoderStream is this side's decoder stream, and out the buffer
	// decoder instructions are sent on it from.
	decoderStream *quic.Stream
	out           []byte
	// resume decodes again the streams whose field sections were waiting
	// for what the peer's encoder stream has just brought.
	resume func()
}

// maxHeldBytes bounds what may arrive behind a field section that waits on
// the encoder stream, beyond the section limit, before its stream is given
// up on: QUIC gives the room back as data arrives, so nothing else would.
const maxHeldBytes = 1 << 20

// openStreams opens this side's control stream and sends SETTINGS on it,
// with extra settings of the side's own. A capacity above zero turns QPACK's
// dynamic table on: the QPACK encoder and decoder streams are opened first,
// dec decodes with the table from then on, allowing blocked streams to wait
// on it, and resume is what decodes them again; see dynamicQPACK.
func (p *peerStreams) openStreams(qc *quic.Conn, maxFieldSection, capacity, blocked int, dec *qpack.Decoder, resume func(), extra ...[2]uint64) (*quic.Stream, error) {
	if capacity > 0 {
		encoder, encErr := openUni(qc, streamQPACKEncoder)
		decoder, decErr := openUni(qc, streamQPACKDecoder)
		if err := errors.Join(encErr, decErr); err != nil {
			return nil, err
		}
		dec.EnableDynamic(uint64(capacity), max(blocked, 0))
		p.setQPACK(&dynamicQPACK{
			dec:           dec,
			enc:           qpack.NewEncoder(uint64(capacity), func(b []byte) error { return encoder.Write(b, false) }),
			decoderStream: decoder,
			resume:        resume,
		})
		extra = append(extra, [2]uint64{settingQPACKMaxTableCapacity, uint64(capacity)}, [2]uint64{settingQPACKBlockedStreams, uint64(max(blocked, 0))})
	}
	return openControl(qc, maxFieldSection, extra...)
}

// setQPACK turns the connection's dynamic table on, and starts the encoder
// if the peer's SETTINGS have allowed it a table already.
func (p *peerStreams) setQPACK(q *dynamicQPACK) {
	p.qpack.Store(q)
	if c := p.peerTable.Load(); c > 0 {
		q.enc.SetPeerSettings(c, p.peerBlocked.Load())
	}
}

// openUni opens a unidirectional stream of type typ.
func openUni(qc *quic.Conn, typ byte) (*quic.Stream, error) {
	s, err := qc.OpenUniStream()
	if err == nil {
		err = s.Write([]byte{typ}, false)
	}
	return s, err
}

// flush sends what the decoder owes the peer's encoder.
func (q *dynamicQPACK) flush() {
	if q.out = q.dec.AppendInstructions(q.out[:0]); len(q.out) > 0 {
		_ = q.decoderStream.Write(q.out, false)
	}
}

// cancel tells the peer's encoder that the field sections of a stream will
// not all be decoded; see qpack.Decoder.Cancel.
func (q *dynamicQPACK) cancel(streamID uint64) {
	q.dec.Cancel(streamID)
	q.flush()
}

// qpackEncoder is the connection's QPACK encoder, or nil when its dynamic
// table is off.
func (p *peerStreams) qpackEncoder() *qpack.Encoder {
	if q := p.qpack.Load(); q != nil {
		return q.enc
	}
	return nil
}

// openControl opens this side's control stream and sends SETTINGS on it,
// with extra settings of the side's own after those both sides send.
func openControl(qc *quic.Conn, maxFieldSection int, extra ...[2]uint64) (*quic.Stream, error) {
	s, err := qc.OpenUniStream()
	if err != nil {
		return nil, err
	}
	b := quic.AppendVarint(nil, streamControl)
	// The dynamic table capacity and blocked streams are left at their
	// default of zero, which is what keeps the QPACK streams silent.
	b = appendSettings(b, append([][2]uint64{{settingMaxFieldSectionSize, uint64(maxFieldSection)}}, extra...)...)
	return s, s.Write(b, false)
}

// uniStream is a unidirectional stream the peer opened.
type uniStream struct {
	peer   *peerStreams
	s      *quic.Stream
	typ    int64
	head   []byte
	parser frameParser
	// fail ends the connection; it is how errors on the stream are
	// reported.
	fail func(error)
}

func newUniStream(peer *peerStreams, s *quic.Stream, fail func(error)) *uniStream {
	return &uniStream{peer: peer, s: s, typ: -1, fail: fail, parser: frameParser{maxFrame: 16 << 10}}
}

func (u *uniStream) feed(data []byte, fin bool) {
	if err := u.handle(data, fin); err != nil {
		u.fail(err)
	}
}

func (u *uniStream) handle(data []byte, fin bool) error {
	if u.typ < 0 {
		u.head = append(u.head, data...)
		typ, n := quic.ReadVarint(u.head)
		if n == 0 {
			return nil
		}
		u.typ = int64(typ)
		data = u.head[n:]
		u.head = nil
		p := u.peer
		switch typ {
		case streamControl:
			if p.control {
				return connErr(ErrCodeStreamCreationError, "second control stream")
			}
			p.control = true
		case streamQPACKEncoder:
			if p.encoder {
				return connErr(ErrCodeStreamCreationError, "second QPACK encoder stream")
			}
			p.encoder = true
		case streamQPACKDecoder:
			if p.decoder {
				return connErr(ErrCodeStreamCreationError, "second QPACK decoder stream")
			}
			p.decoder = true
		case streamPush:
			// Push is never enabled: no MAX_PUSH_ID is sent, and a client
			// may not push at all.
			return connErr(ErrCodeIDError, "push stream without MAX_PUSH_ID")
		default:
			// Unknown stream types are for extensions; nothing here reads
			// them (RFC 9114 section 6.2).
			u.s.StopSending(uint64(ErrCodeStreamCreationError))
			return nil
		}
	}
	switch u.typ {
	case streamControl:
		if err := u.parser.feed(data, func([]byte) error {
			return connErr(ErrCodeFrameUnexpected, "DATA on the control stream")
		}, u.controlFrame); err != nil {
			return err
		}
	case streamQPACKEncoder:
		if q := u.peer.qpack.Load(); q != nil {
			if err := q.dec.FeedEncoder(data); err != nil {
				return connErr(ErrCodeQPACKEncoderStreamError, err.Error())
			}
			q.flush()
			q.resume()
			break
		}
		// This side allows no dynamic table, so the peer may only set the
		// capacity to zero; anything it inserts is an error (RFC 9204
		// section 4.3).
		if err := u.encoderInstructions(data); err != nil {
			return err
		}
	case streamQPACKDecoder:
		if q := u.peer.qpack.Load(); q != nil {
			if err := q.enc.FeedDecoder(data); err != nil {
				return connErr(ErrCodeQPACKDecoderStreamError, err.Error())
			}
		}
		// Without a dynamic table, every field section sent from here is
		// encoded without it, so the peer has nothing to acknowledge.
	default:
		return nil
	}
	if fin {
		return connErr(ErrCodeClosedCriticalStream, "critical stream closed")
	}
	return nil
}

// encoderInstructions checks what the peer sends on its QPACK encoder
// stream. This side sets a dynamic table capacity of zero, so the only
// instruction the peer may send is one setting the capacity to zero; an
// insertion or a duplicate refers to a table that does not exist.
func (u *uniStream) encoderInstructions(data []byte) error {
	u.head = append(u.head, data...)
	for len(u.head) > 0 {
		b := u.head[0]
		if b&0xe0 != 0x20 {
			// Insert With Name Reference, Insert With Literal Name or
			// Duplicate, none of which a table of no capacity can hold.
			return connErr(ErrCodeQPACKEncoderStreamError, "QPACK insertion with a dynamic table capacity of zero")
		}
		capacity, n, err := readPrefixedInt(u.head, 5)
		if err != nil {
			// An integer too long for 64 bits can set no capacity, and
			// taking it as complete would consume nothing and loop.
			return connErr(ErrCodeQPACKEncoderStreamError, "QPACK integer overflow on the encoder stream")
		}
		if n == 0 {
			// The instruction is not all here yet.
			return nil
		}
		if capacity != 0 {
			return connErr(ErrCodeQPACKEncoderStreamError, "QPACK dynamic table capacity above the maximum of zero")
		}
		u.head = u.head[n:]
	}
	u.head = nil
	return nil
}

// errIntegerOverflow reports a prefixed integer longer than 64 bits can hold.
var errIntegerOverflow = errors.New("http3: prefixed integer overflow")

// readPrefixedInt reads an integer with an n-bit prefix from the front of b
// (RFC 7541 section 5.1), reporting how many bytes it took: zero when it is
// not all there yet. An integer too long to hold is errIntegerOverflow, never
// a complete value of zero bytes, so a caller cannot loop on it.
func readPrefixedInt(b []byte, n uint8) (uint64, int, error) {
	if len(b) == 0 {
		return 0, 0, nil
	}
	mask := uint64(1)<<n - 1
	v := uint64(b[0]) & mask
	if v < mask {
		return v, 1, nil
	}
	var shift uint
	for i := 1; i < len(b); i++ {
		v += uint64(b[i]&0x7f) << shift
		if b[i]&0x80 == 0 {
			return v, i + 1, nil
		}
		if shift += 7; shift >= 56 {
			return 0, 0, errIntegerOverflow
		}
	}
	return 0, 0, nil
}

func (u *uniStream) controlFrame(typ uint64, payload []byte) error {
	p := u.peer
	if !p.settings {
		if typ != frameSettings {
			return connErr(ErrCodeMissingSettings, "control stream does not start with SETTINGS")
		}
		p.settings = true
		maxField, limited, err := parseSettings(payload)
		if err != nil {
			// Nothing of a malformed SETTINGS frame is taken.
			return err
		}
		if limited {
			p.maxFieldSection.Store(maxField)
			p.fieldLimited.Store(true)
		}
		if c := settingValue(payload, settingQPACKMaxTableCapacity); c > 0 {
			blocked := settingValue(payload, settingQPACKBlockedStreams)
			p.peerBlocked.Store(blocked)
			p.peerTable.Store(c)
			if q := p.qpack.Load(); q != nil {
				q.enc.SetPeerSettings(c, blocked)
			}
		}
		return nil
	}
	switch typ {
	case frameSettings:
		return connErr(ErrCodeFrameUnexpected, "second SETTINGS")
	case frameGoAway:
		id, n := quic.ReadVarint(payload)
		if n == 0 || n != len(payload) {
			return connErr(ErrCodeFrameError, "malformed GOAWAY")
		}
		// A server goes away at a request stream, a client at a push ID,
		// and neither may raise what it named before (RFC 9114 section
		// 5.2).
		if p.isClient && id&0x3 != 0 {
			return connErr(ErrCodeIDError, "GOAWAY with a stream that is not a request stream")
		}
		if p.goneAway && id > p.goAwayID {
			return connErr(ErrCodeIDError, "GOAWAY raising the identifier it named before")
		}
		p.goneAway, p.goAwayID = true, id
		if p.onGoAway != nil {
			return p.onGoAway(id)
		}
	case frameMaxPushID:
		id, n := quic.ReadVarint(payload)
		if n == 0 || n != len(payload) {
			return connErr(ErrCodeFrameError, "malformed MAX_PUSH_ID")
		}
		if p.isClient {
			return connErr(ErrCodeFrameUnexpected, "MAX_PUSH_ID from a server")
		}
		if p.maxPushID > 0 && id < p.maxPushID {
			return connErr(ErrCodeIDError, "MAX_PUSH_ID lowering what it granted before")
		}
		p.maxPushID = id
	case frameCancelPush:
		if _, n := quic.ReadVarint(payload); n == 0 || n != len(payload) {
			return connErr(ErrCodeFrameError, "malformed CANCEL_PUSH")
		}
		// Nothing here promises a push, so there is none to cancel.
		return connErr(ErrCodeIDError, "CANCEL_PUSH without a promised push")
	case frameData, frameHeaders, framePushPromise:
		return connErr(ErrCodeFrameUnexpected, "request frame on the control stream")
	default:
		if reservedFrame(typ) {
			return connErr(ErrCodeFrameUnexpected, "HTTP/2 frame type")
		}
	}
	return nil
}

// errFieldSectionTooLarge is what sending a header or trailer section fails
// with when it weighs more than the peer's SETTINGS_MAX_FIELD_SECTION_SIZE
// allows: the peer would refuse it (RFC 9114 section 4.2.2), so it is not
// sent.
var errFieldSectionTooLarge = errors.New("http3: field section larger than the peer's SETTINGS_MAX_FIELD_SECTION_SIZE")

// fieldLimit is the weight, counted as fieldSize counts it, that the peer's
// SETTINGS allow a field section, and whether they set a limit: a section
// sent before they arrive is not held to one.
func (p *peerStreams) fieldLimit() (uint64, bool) {
	if !p.fieldLimited.Load() {
		return 0, false
	}
	return p.maxFieldSection.Load(), true
}

// statusSize is the weight of a response's :status field.
const statusSize = len(":status") + 3 + 32

// lengthSize is the weight of a content-length field of n.
func lengthSize(n int64) uint64 {
	var digits [20]byte
	return fieldSize("content-length", string(strconv.AppendInt(digits[:0], n, 10)))
}

// fieldSize is what a field weighs against SETTINGS_MAX_FIELD_SECTION_SIZE:
// its name and value uncompressed, and 32 more (RFC 9114 section 4.2.2).
func fieldSize(name, value string) uint64 { return uint64(len(name)+len(value)) + 32 }

// headerSize is the weight of the fields appendHeader sends of header.
func headerSize(header stdhttp.Header, skip func(string) bool) uint64 {
	var n uint64
	for key, values := range header {
		name := lowerKey(key)
		if connectionHeader(name) || skip != nil && skip(name) {
			continue
		}
		for _, value := range values {
			n += fieldSize(name, value)
		}
	}
	return n
}

// trailerSize is the weight of the fields appendTrailer sends of trailer.
func trailerSize(trailer stdhttp.Header) uint64 {
	var n uint64
	if len(trailer) == 0 {
		return 0
	}
	for key, values := range trailer {
		name := strings.ToLower(key)
		if !validTrailer(name, values) {
			continue
		}
		for _, value := range values {
			n += fieldSize(name, value)
		}
	}
	return n
}

// fieldsSize is the weight of a list of fields.
func fieldsSize(fields []qpack.HeaderField) uint64 {
	var n uint64
	for _, f := range fields {
		n += fieldSize(f.Name, f.Value)
	}
	return n
}

// closeWith ends a QUIC connection with the code an error calls for.
func closeWith(qc *quic.Conn, err error) {
	var ce *connError
	switch {
	case errors.As(err, &ce):
		qc.Close(uint64(ce.code), ce.reason)
	case errors.Is(err, qpack.ErrDecompression):
		qc.Close(uint64(ErrCodeQPACKDecompressionFailed), err.Error())
	default:
		qc.Close(uint64(ErrCodeInternalError), err.Error())
	}
}

// abortStream ends both directions of a request stream with code.
func abortStream(s *quic.Stream, code ErrorCode) {
	s.StopSending(uint64(code))
	s.Reset(uint64(code))
}
