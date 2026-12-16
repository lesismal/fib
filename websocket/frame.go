// Package websocket implements RFC 6455 handshakes, incremental frame parsing,
// message reassembly, and response framing.
package websocket

import (
	"encoding/binary"
	"errors"
	"unicode/utf8"

	"github.com/lesismal/fib/bufferpool"
)

type Opcode byte

const (
	Continuation Opcode = 0x0
	Text         Opcode = 0x1
	Binary       Opcode = 0x2
	Close        Opcode = 0x8
	Ping         Opcode = 0x9
	Pong         Opcode = 0xa
)

const (
	CloseNormal          = 1000
	CloseGoingAway       = 1001
	CloseProtocolError   = 1002
	CloseUnsupportedData = 1003
	CloseInvalidPayload  = 1007
	ClosePolicyViolation = 1008
	CloseMessageTooBig   = 1009
	CloseInternalError   = 1011
)

var (
	ErrProtocol       = errors.New("websocket: protocol error")
	ErrMessageTooBig  = errors.New("websocket: message too large")
	ErrInvalidPayload = errors.New("websocket: invalid payload")
)

const maxRetainedFrameBuffer = 64 << 10

type Event struct {
	Opcode  Opcode
	Payload []byte
	// Fin reports that this is the last frame of its message. It is true for
	// every event but those of a parser that delivers frames as they arrive,
	// which SetPerFrame turns on, where a message may take several.
	Fin bool
}

type fragmentedMessage struct {
	opcode     Opcode
	compressed bool
	data       []byte
}

type Parser struct {
	maxMessageBytes int64
	buffer          []byte
	owned           []byte
	borrowedTail    []byte
	pendingConsume  int
	// extra is the state of messages that are fragmented, compressed, or text
	// whose frame arrives in pieces, allocated by the first such message and
	// kept from then on. An unfragmented message whose frame arrives whole
	// never needs it, so a connection that only ever receives those does not
	// carry it, which every connection of a server otherwise would.
	extra *parserExtra
	// fromServer makes the parser read the frames a server sends, which are
	// unmasked, instead of the masked frames a client sends. Either side must
	// reject a frame masked the other way (RFC 6455 section 5.1).
	fromServer     bool
	borrowedBuffer bool
	// perFrame emits every frame of a data message as it completes instead of
	// reassembling the message.
	perFrame bool
	// deflate says permessage-deflate was negotiated, so a data message may
	// arrive compressed. contextTakeover says the peer compresses each message
	// with the context of the ones before it, whose tail the window in extra
	// then keeps.
	deflate         bool
	contextTakeover bool
}

// parserExtra is the part of a Parser's state that only some messages need;
// see Parser.extra.
type parserExtra struct {
	// fragment is the data message being received while it takes more than
	// one frame, and nil between messages. Per frame it is frameMessage, the
	// state of the message, which then holds no payload of its own.
	fragment     *fragmentedMessage
	frameMessage fragmentedMessage
	// text validates the UTF-8 of the text message being received, and
	// textChecked counts the payload bytes of the frame at the head of buffer
	// that it has already seen while that frame was incomplete.
	text        utf8Validator
	textChecked int
	// window is the tail of what the peer sent before, when it compresses
	// with that context.
	window []byte
	// inflated holds the last message FeedOneBorrowed decompressed.
	inflated []byte
}

// more returns the parser's extra state, allocating it for the first message
// that needs it.
func (p *Parser) more() *parserExtra {
	if p.extra == nil {
		p.extra = &parserExtra{}
	}
	return p.extra
}

// fragment returns the data message being received over several frames, or
// nil between messages.
func (p *Parser) fragment() *fragmentedMessage {
	if p.extra == nil {
		return nil
	}
	return p.extra.fragment
}

func NewParser(maxMessageBytes int64) *Parser {
	if maxMessageBytes <= 0 {
		maxMessageBytes = 16 << 20
	}
	return &Parser{maxMessageBytes: maxMessageBytes}
}

// NewServerFrameParser returns a parser for the unmasked frames a server sends,
// which is what a client reads.
func NewServerFrameParser(maxMessageBytes int64) *Parser {
	p := NewParser(maxMessageBytes)
	p.fromServer = true
	return p
}

// SetPerFrame chooses whether a fragmented data message is emitted frame by
// frame, each event carrying Fin, or held until it can be emitted whole. Per
// frame nothing accumulates between frames, so a peer may stream a message far
// larger than maxMessageBytes, which then bounds one frame rather than the
// message. A compressed message is the exception: its frames cannot be
// inflated one by one, so it is reassembled either way and emitted whole with
// Fin set.
func (p *Parser) SetPerFrame(on bool) { p.perFrame = on }

func (p *Parser) Reset() {
	if p.borrowedBuffer {
		p.buffer = nil
	} else {
		p.buffer = p.buffer[:0]
	}
	p.dropExtra()
	p.pendingConsume = 0
	p.borrowedBuffer = false
	p.borrowedTail = nil
	if len(p.buffer) == 0 {
		p.buffer = nil
		p.releaseOwned()
	}
}

// Feed parses frames and returns complete messages and control frames. A
// parser from NewParser reads a client's masked frames; see
// NewServerFrameParser for the other direction. Fragmented data messages are
// reassembled before being returned, unless SetPerFrame says otherwise.
func (p *Parser) Feed(data []byte) ([]Event, error) {
	var events []Event
	for {
		event, complete, err := p.FeedOne(data)
		data = nil
		if err != nil || !complete {
			return events, err
		}
		events = append(events, event)
	}
}

// FeedOne returns at most one complete event without allocating an event
// slice. Call it again with nil to drain additional frames already buffered.
func (p *Parser) FeedOne(data []byte) (Event, bool, error) {
	return p.feedOne(data, false, nil)
}

// FeedOneBorrowed is the allocation-free variant used by ServerHandler for
// unfragmented frames. Event.Payload remains valid only until the next parser
// call and must not be retained by the callback.
func (p *Parser) FeedOneBorrowed(data []byte) (Event, bool, error) {
	return p.feedOne(data, true, nil)
}

// feedOneBorrowedSettings is FeedOneBorrowed for a connection whose settings
// carry a text validator of its own; nil is utf8.Valid.
func (p *Parser) feedOneBorrowedSettings(data []byte, settings *connSettings) (Event, bool, error) {
	return p.feedOne(data, true, settings)
}

// ReleaseBorrowed detaches any input buffer retained by FeedOneBorrowed. It is
// cheap to call after each network-data callback.
func (p *Parser) ReleaseBorrowed() {
	if p.pendingConsume != 0 {
		p.consume(p.pendingConsume)
		p.pendingConsume = 0
	}
	p.borrowedTail = nil
	p.releaseInflated()
	if p.borrowedBuffer {
		p.buffer = nil
		p.borrowedBuffer = false
	}
	if len(p.buffer) == 0 {
		// Nothing is half-parsed, so the adopted array can go back for another
		// connection to use until this one needs one again.
		p.buffer = nil
		p.releaseOwned()
	}
}

// releaseOwned returns the adopted array to the pool. The caller must have
// established that no partial frame still lives in it. An array one large
// message grew goes back as well: it returns to the class its capacity
// belongs to, so it can never be handed to a connection that asked for an
// ordinary one.
func (p *Parser) releaseOwned() {
	bufferpool.Put(p.owned)
	p.owned = nil
}

func (p *Parser) feedOne(data []byte, borrowPayload bool, settings *connSettings) (Event, bool, error) {
	if p.pendingConsume != 0 {
		p.consume(p.pendingConsume)
		p.pendingConsume = 0
	}
	if len(p.buffer) == 0 && len(p.borrowedTail) != 0 {
		p.buffer = p.borrowedTail
		p.borrowedTail = nil
		p.borrowedBuffer = true
	}
	if borrowPayload && len(p.buffer) == 0 && len(data) != 0 {
		p.buffer = data
		p.borrowedBuffer = true
	} else if borrowPayload && !p.borrowedBuffer && len(p.buffer) != 0 && len(data) != 0 {
		p.buffer, p.borrowedTail = appendCurrentFrame(p.buffer, data)
		p.keepOwned()
	} else {
		if p.borrowedBuffer && len(data) != 0 {
			// The partial frame still lives in the read buffer, which is not
			// this parser's to append to: the bytes past it belong to whoever
			// lent it. Copy it out first.
			p.adopt()
		}
		p.buffer = bufferpool.Append(p.buffer, data)
		p.keepOwned()
	}
	for {
		if event, size, err, ok := p.shortFrame(settings); ok {
			if err != nil {
				p.buffer = nil
				p.releaseOwned()
				p.borrowedBuffer = false
				p.borrowedTail = nil
				p.dropExtra()
				return Event{}, false, err
			}
			p.finishFrame(size, borrowPayload)
			return event, true, nil
		}
		event, emit, complete, err := p.next(borrowPayload, settings)
		if err != nil {
			p.buffer = nil
			p.releaseOwned()
			p.borrowedBuffer = false
			p.borrowedTail = nil
			p.dropExtra()
			return Event{}, false, err
		}
		if !complete {
			// A fragment emits nothing, so the bytes that followed it in the
			// same read must be picked up here rather than on the next call.
			if len(p.buffer) == 0 && len(p.borrowedTail) != 0 {
				p.buffer = p.borrowedTail
				p.borrowedTail = nil
				p.borrowedBuffer = true
				continue
			}
			if p.borrowedBuffer && len(p.buffer) != 0 {
				p.adopt()
			}
			return Event{}, false, nil
		}
		if emit {
			return event, true, nil
		}
	}
}

// keepOwned remembers the parser-owned array behind buffer so a later adopt can
// reuse it. An emptied or borrowed buffer must not displace a larger array that
// is still worth keeping, so the retained one only ever grows.
func (p *Parser) keepOwned() {
	if p.borrowedBuffer || cap(p.buffer) < cap(p.owned) {
		return
	}
	p.owned = p.buffer
}

// adopt copies the borrowed tail into the parser's own array so the read
// buffer can go back to its pool. At high message rates almost every read ends
// mid-frame, so the array is retained and reused across reads rather than
// allocated each time.
func (p *Parser) adopt() {
	capacity := len(p.buffer)
	// Sizing to the whole frame avoids regrowing while the rest of it arrives,
	// but only up to the retention limit: a peer that announces a huge frame
	// must not make every connection reserve it from the first bytes onward.
	if frameEnd, known := frameSize(p.buffer); known && frameEnd > capacity &&
		uint64(frameEnd) <= uint64(p.maxMessageBytes)+14 {
		if frameEnd > maxRetainedFrameBuffer {
			frameEnd = maxRetainedFrameBuffer
		}
		if frameEnd > capacity {
			capacity = frameEnd
		}
	}
	if cap(p.owned) < capacity {
		bufferpool.Put(p.owned)
		p.owned = bufferpool.Get(capacity)
	}
	p.owned = append(p.owned[:0], p.buffer...)
	p.buffer = p.owned
	p.borrowedBuffer = false
}

// appendCurrentFrame grows buffer, which the parser owns, through the pool
// with as much of data as the frame being received still needs, and returns
// what is left of data for the frame after it.
func appendCurrentFrame(buffer, data []byte) ([]byte, []byte) {
	for {
		frameEnd, known := frameSize(buffer)
		if known {
			need := frameEnd - len(buffer)
			if need <= 0 || need >= len(data) {
				return bufferpool.Append(buffer, data), nil
			}
			return bufferpool.Append(buffer, data[:need]), data[need:]
		}
		need := frameHeaderSize(buffer) - len(buffer)
		if need <= 0 || need >= len(data) {
			return bufferpool.Append(buffer, data), nil
		}
		buffer = bufferpool.Append(buffer, data[:need])
		data = data[need:]
	}
}

func frameHeaderSize(data []byte) int {
	if len(data) < 2 {
		return 2
	}
	size := 2
	if data[1]&0x80 != 0 {
		size += 4
	}
	switch data[1] & 0x7f {
	case 126:
		return size + 2
	case 127:
		return size + 8
	default:
		return size
	}
}

func frameSize(data []byte) (int, bool) {
	headerSize := frameHeaderSize(data)
	if len(data) < headerSize {
		return 0, false
	}
	payloadLen := uint64(data[1] & 0x7f)
	if payloadLen == 126 {
		payloadLen = uint64(binary.BigEndian.Uint16(data[2:4]))
	} else if payloadLen == 127 {
		payloadLen = binary.BigEndian.Uint64(data[2:10])
	}
	if payloadLen > uint64(^uint(0)>>1)-uint64(headerSize) {
		return 0, false
	}
	return headerSize + int(payloadLen), true
}

// shortFrame parses, in place, one complete text or binary frame of at most
// 125 bytes that is final and uncompressed: the shape an echo's frames arrive
// in, and the one the general state machine is busiest with. It reports ok
// false for anything else (a control frame, a long, fragmented or compressed
// frame, a mask the direction forbids, a frame not yet whole, a message past
// the limit), leaving the frame to next, which also reports protocol errors.
// A text payload is validated with the parser's validator, utf8.Valid when it
// has none. The frame must be consumed by the caller as next's are.
func (p *Parser) shortFrame(settings *connSettings) (Event, int, error, bool) {
	if p.perFrame {
		return Event{}, 0, nil, false
	}
	if extra := p.extra; extra != nil && (extra.fragment != nil || extra.textChecked != 0) {
		return Event{}, 0, nil, false
	}
	buf := p.buffer
	if len(buf) < 2 {
		return Event{}, 0, nil, false
	}
	first, second := buf[0], buf[1]
	if first&0x80 == 0 || first&0x70 != 0 {
		return Event{}, 0, nil, false
	}
	opcode := Opcode(first & 0x0f)
	if opcode != Text && opcode != Binary {
		return Event{}, 0, nil, false
	}
	masked := second&0x80 != 0
	if masked == p.fromServer {
		return Event{}, 0, nil, false
	}
	n := int(second & 0x7f)
	if n >= 126 || int64(n) > p.maxMessageBytes {
		return Event{}, 0, nil, false
	}
	headerLen := 2
	if masked {
		headerLen += 4
	}
	total := headerLen + n
	if len(buf) < total {
		return Event{}, 0, nil, false
	}
	payload := buf[headerLen:total]
	if masked {
		applyMask(payload, buf[2:6])
	}
	if opcode == Text {
		if !validText(payload, settings) {
			return Event{}, 0, ErrInvalidPayload, true
		}
	}
	if extra := p.extra; extra != nil {
		extra.textChecked = 0
		extra.text.reset()
	}
	return Event{Opcode: opcode, Payload: payload, Fin: true}, total, nil, true
}

func (p *Parser) next(borrowPayload bool, settings *connSettings) (Event, bool, bool, error) {
	if len(p.buffer) < 2 {
		return Event{}, false, false, nil
	}
	first, second := p.buffer[0], p.buffer[1]
	fin := first&0x80 != 0
	opcode := Opcode(first & 0x0f)
	masked := second&0x80 != 0
	// RSV1 marks the first frame of a compressed message (RFC 7692 section
	// 6), and only once permessage-deflate is in use.
	compressed := first&0x40 != 0
	if first&0x30 != 0 || masked == p.fromServer ||
		(compressed && (!p.deflate || (opcode != Text && opcode != Binary))) {
		return Event{}, false, false, ErrProtocol
	}
	control := opcode >= 0x8
	if control && (!fin || second&0x7f > 125) {
		return Event{}, false, false, ErrProtocol
	}
	fragment := p.fragment()
	switch opcode {
	case Continuation:
		if fragment == nil {
			return Event{}, false, false, ErrProtocol
		}
	case Text, Binary:
		if fragment != nil {
			return Event{}, false, false, ErrProtocol
		}
	case Close, Ping, Pong:
	default:
		return Event{}, false, false, ErrProtocol
	}

	offset := 2
	payloadLen := uint64(second & 0x7f)
	if payloadLen == 126 {
		if len(p.buffer) < offset+2 {
			return Event{}, false, false, nil
		}
		payloadLen = uint64(binary.BigEndian.Uint16(p.buffer[offset : offset+2]))
		offset += 2
		if payloadLen < 126 {
			return Event{}, false, false, ErrProtocol
		}
	} else if payloadLen == 127 {
		if len(p.buffer) < offset+8 {
			return Event{}, false, false, nil
		}
		payloadLen = binary.BigEndian.Uint64(p.buffer[offset : offset+8])
		offset += 8
		if payloadLen < 65536 || payloadLen>>63 != 0 {
			return Event{}, false, false, ErrProtocol
		}
	}
	// A control frame's length fits its second byte, which was bounded above.
	current := int64(0)
	if fragment != nil {
		current = int64(len(fragment.data))
	}
	if !control && (payloadLen > uint64(p.maxMessageBytes) || current > p.maxMessageBytes-int64(payloadLen)) {
		return Event{}, false, false, ErrMessageTooBig
	}
	var mask []byte
	if masked {
		if len(p.buffer) < offset+4 {
			return Event{}, false, false, nil
		}
		mask = p.buffer[offset : offset+4]
		offset += 4
	}
	// A compressed message's text is checked once it is decompressed.
	text := (opcode == Text && !compressed) ||
		(opcode == Continuation && fragment.opcode == Text && !fragment.compressed)
	if payloadLen > uint64(len(p.buffer)-offset) {
		if text && (settings == nil || settings.validateText == nil) && !p.checkPartialText(p.buffer[offset:], mask) {
			return Event{}, false, false, ErrInvalidPayload
		}
		return Event{}, false, false, nil
	}
	frameEnd := offset + int(payloadLen)
	checked := 0
	if extra := p.extra; extra != nil {
		checked = extra.textChecked
		extra.textChecked = 0
	}
	var payload []byte
	if borrowPayload {
		payload = p.buffer[offset:frameEnd]
		if masked {
			applyMask(payload, mask)
		}
	} else {
		payload = make([]byte, int(payloadLen))
		copy(payload, p.buffer[offset:frameEnd])
		if masked {
			applyMask(payload, mask)
		}
	}

	if control {
		if opcode == Close {
			if len(payload) == 1 || (len(payload) >= 2 && !validCloseCode(binary.BigEndian.Uint16(payload[:2]))) {
				return Event{}, false, false, ErrProtocol
			}
			if len(payload) > 2 && !utf8.Valid(payload[2:]) {
				return Event{}, false, false, ErrInvalidPayload
			}
		}
		p.finishFrame(frameEnd, borrowPayload)
		return Event{Opcode: opcode, Payload: payload, Fin: true}, true, true, nil
	}
	if opcode == Text || opcode == Binary {
		if fin && compressed {
			payload, err := p.inflate(payload, borrowPayload)
			if err != nil {
				return Event{}, false, false, err
			}
			if opcode == Text && !validText(payload, settings) {
				return Event{}, false, false, ErrInvalidPayload
			}
			p.finishFrame(frameEnd, borrowPayload)
			return Event{Opcode: opcode, Payload: payload, Fin: true}, true, true, nil
		}
		if fin {
			if text {
				if settings != nil && settings.validateText != nil {
					if !validText(payload, settings) {
						return Event{}, false, false, ErrInvalidPayload
					}
				} else if checked == 0 {
					if !utf8.Valid(payload) {
						return Event{}, false, false, ErrInvalidPayload
					}
				} else if !p.extra.text.write(payload[checked:]) || !p.extra.text.complete() {
					return Event{}, false, false, ErrInvalidPayload
				}
				if extra := p.extra; extra != nil {
					extra.text.reset()
				}
			}
			p.finishFrame(frameEnd, borrowPayload)
			return Event{Opcode: opcode, Payload: payload, Fin: true}, true, true, nil
		}
		extra := p.more()
		if text && (settings == nil || settings.validateText == nil) && !extra.text.write(payload[checked:]) {
			return Event{}, false, false, ErrInvalidPayload
		}
		if p.perFrame && !compressed {
			// The frame goes out as it is and nothing is kept but the opcode
			// the continuations belong to.
			extra.frameMessage = fragmentedMessage{opcode: opcode}
			extra.fragment = &extra.frameMessage
			p.finishFrame(frameEnd, borrowPayload)
			return Event{Opcode: opcode, Payload: payload}, true, true, nil
		}
		extra.fragment = &fragmentedMessage{opcode: opcode, compressed: compressed, data: append([]byte(nil), payload...)}
		p.consume(frameEnd)
		return Event{}, false, true, nil
	}
	// A continuation has a fragment, which lives in extra.
	extra := p.extra
	if text && (settings == nil || settings.validateText == nil) && (!extra.text.write(payload[checked:]) || (fin && !extra.text.complete())) {
		return Event{}, false, false, ErrInvalidPayload
	}
	if p.perFrame && !fragment.compressed {
		event := Event{Opcode: fragment.opcode, Payload: payload, Fin: fin}
		if fin {
			extra.text.reset()
			extra.fragment = nil
		}
		p.finishFrame(frameEnd, borrowPayload)
		return event, true, true, nil
	}
	fragment.data = append(fragment.data, payload...)
	p.consume(frameEnd)
	if !fin {
		return Event{}, false, true, nil
	}
	event := Event{Opcode: fragment.opcode, Payload: fragment.data, Fin: true}
	if fragment.compressed {
		var err error
		if event.Payload, err = p.inflate(event.Payload, borrowPayload); err != nil {
			return Event{}, false, false, err
		}
		if event.Opcode == Text && !validText(event.Payload, settings) {
			return Event{}, false, false, ErrInvalidPayload
		}
	} else if event.Opcode == Text && settings != nil && settings.validateText != nil && !validText(event.Payload, settings) {
		return Event{}, false, false, ErrInvalidPayload
	}
	extra.text.reset()
	extra.fragment = nil
	return event, true, true, nil
}

// inflate decompresses a message. For FeedOneBorrowed it decompresses into a
// pooled array the parser holds until ReleaseBorrowed, since the payload need
// only last until the next parser call; Feed hands each message out, so each
// gets an array of its own.
func (p *Parser) inflate(compressed []byte, borrowed bool) ([]byte, error) {
	extra := p.more()
	var dst []byte
	if borrowed {
		dst = extra.inflated[:0]
	}
	var window []byte
	if p.contextTakeover {
		window = extra.window
	}
	message, err := decompressMessage(dst, compressed, window, p.maxMessageBytes)
	if err != nil {
		return nil, err
	}
	if borrowed {
		extra.inflated = message
	}
	if p.contextTakeover {
		extra.window = keepWindow(extra.window, message)
	}
	return message, nil
}

func (p *Parser) releaseInflated() {
	if extra := p.extra; extra != nil && extra.inflated != nil {
		bufferpool.Put(extra.inflated)
		extra.inflated = nil
	}
}

// dropExtra forgets every message in progress, with the window and the
// inflated message, which go with the extra state that holds them.
func (p *Parser) dropExtra() {
	p.releaseInflated()
	p.extra = nil
}

// checkPartialText validates the payload bytes of an incomplete text frame
// that arrived since the last call, so invalid UTF-8 fails the connection
// without waiting for the rest of the frame. available is the payload received
// so far, still masked when mask is set.
// validText reports whether a complete text payload is valid UTF-8: the
// connection's validator when its settings carry one, utf8.Valid otherwise.
func validText(payload []byte, settings *connSettings) bool {
	if settings != nil && settings.validateText != nil {
		return settings.validateText(payload)
	}
	return utf8.Valid(payload)
}

func (p *Parser) checkPartialText(available, mask []byte) bool {
	checked := 0
	if p.extra != nil {
		checked = p.extra.textChecked
	}
	if len(available) <= checked {
		return true
	}
	extra := p.more()
	if mask == nil {
		if !extra.text.write(available[checked:]) {
			return false
		}
	} else {
		var chunk [512]byte
		for i := checked; i < len(available); {
			n := copy(chunk[:], available[i:])
			for j := 0; j < n; j++ {
				chunk[j] ^= mask[(i+j)&3]
			}
			if !extra.text.write(chunk[:n]) {
				return false
			}
			i += n
		}
	}
	extra.textChecked = len(available)
	return true
}

// applyMask masks b in place with the 4-byte key mask, which masking the
// masked bytes again undoes. It goes a word at a time, four words to a step,
// and reslices b rather than indexing it. Both matter on x86 (Ryzen 7800X3D):
// masking from one slice into another, or a word to a step, took 52-65ns a
// KiB, and this 25ns; in a pipelined echo the unmasking had cost twice what
// it cost a server masking this way.
func applyMask(b, mask []byte) {
	mask32 := binary.LittleEndian.Uint32(mask)
	mask64 := uint64(mask32) | uint64(mask32)<<32
	for len(b) >= 32 {
		binary.LittleEndian.PutUint64(b, binary.LittleEndian.Uint64(b)^mask64)
		binary.LittleEndian.PutUint64(b[8:], binary.LittleEndian.Uint64(b[8:])^mask64)
		binary.LittleEndian.PutUint64(b[16:], binary.LittleEndian.Uint64(b[16:])^mask64)
		binary.LittleEndian.PutUint64(b[24:], binary.LittleEndian.Uint64(b[24:])^mask64)
		b = b[32:]
	}
	for len(b) >= 8 {
		binary.LittleEndian.PutUint64(b, binary.LittleEndian.Uint64(b)^mask64)
		b = b[8:]
	}
	for i := range b {
		b[i] ^= mask[i&3]
	}
}

func (p *Parser) finishFrame(frameEnd int, borrowed bool) {
	if borrowed {
		p.pendingConsume = frameEnd
	} else {
		p.consume(frameEnd)
	}
}

func (p *Parser) consume(n int) {
	if n == len(p.buffer) {
		switch {
		case p.borrowedBuffer:
			// The retained array is kept: the next partial frame reuses it.
			p.buffer = nil
		case cap(p.buffer) > maxRetainedFrameBuffer:
			// One message grew this parser's array past what is worth keeping
			// attached to a connection. The pool keeps it in the class it
			// belongs to instead.
			p.releaseOwned()
			p.buffer = nil
		default:
			p.buffer = p.buffer[:0]
		}
		p.borrowedBuffer = false
		return
	}
	if p.borrowedBuffer {
		// A borrowed buffer is the read buffer, lent for this callback only,
		// so there is nothing to keep at its front: step past the frame.
		// Moving the rest down over it instead copied everything behind every
		// frame, about k*k/2 frames for a read of k pipelined ones.
		p.buffer = p.buffer[n:]
		return
	}
	copy(p.buffer, p.buffer[n:])
	p.buffer = p.buffer[:len(p.buffer)-n]
}

func validCloseCode(code uint16) bool {
	if code >= 1000 && code <= 1014 {
		return code != 1004 && code != 1005 && code != 1006
	}
	return code >= 3000 && code <= 4999
}

// MarshalFrame builds an unmasked server-to-client frame.
func MarshalFrame(opcode Opcode, payload []byte) ([]byte, error) {
	if opcode != Text && opcode != Binary && opcode != Close && opcode != Ping && opcode != Pong {
		return nil, ErrProtocol
	}
	if opcode >= 0x8 && len(payload) > 125 {
		return nil, ErrProtocol
	}
	headerLen := 2
	if len(payload) >= 126 && len(payload) <= 65535 {
		headerLen += 2
	} else if len(payload) > 65535 {
		headerLen += 8
	}
	frame := make([]byte, headerLen+len(payload))
	frame[0] = 0x80 | byte(opcode)
	offset := 2
	switch {
	case len(payload) < 126:
		frame[1] = byte(len(payload))
	case len(payload) <= 65535:
		frame[1] = 126
		binary.BigEndian.PutUint16(frame[2:4], uint16(len(payload)))
		offset = 4
	default:
		frame[1] = 127
		binary.BigEndian.PutUint64(frame[2:10], uint64(len(payload)))
		offset = 10
	}
	copy(frame[offset:], payload)
	return frame, nil
}

// maxFrameHeader is the longest header a frame can carry: the two bytes every
// frame has, an eight-byte length, and the four-byte mask a client adds.
const maxFrameHeader = 14

// frameHeader writes a frame's header into the front of dst, which must hold
// maxFrameHeader bytes, and returns its length. It fills a buffer the caller
// owns rather than returning an array, so that a header on its way to the
// connection can come from somewhere that does not have to be allocated for
// each frame.
func frameHeader(dst []byte, opcode Opcode, payloadLen int) (int, error) {
	if opcode != Text && opcode != Binary && opcode != Close && opcode != Ping && opcode != Pong {
		return 0, ErrProtocol
	}
	if opcode >= 0x8 && payloadLen > 125 {
		return 0, ErrProtocol
	}
	dst[0] = 0x80 | byte(opcode)
	switch {
	case payloadLen < 126:
		dst[1] = byte(payloadLen)
		return 2, nil
	case payloadLen <= 65535:
		dst[1] = 126
		binary.BigEndian.PutUint16(dst[2:4], uint16(payloadLen))
		return 4, nil
	default:
		dst[1] = 127
		binary.BigEndian.PutUint64(dst[2:10], uint64(payloadLen))
		return 10, nil
	}
}
