//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package websocket

import (
	"bytes"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"
	stdhttp "net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/bufferpool"
	epollhttp "github.com/lesismal/fib/http"
)

const websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

type Config struct {
	// MaxMessageBytes bounds one message, reassembled, or one frame of it
	// when the handler implements FrameHandler.
	MaxMessageBytes int64
	// ValidateText reports whether a text payload is valid UTF-8. It is
	// called for each complete text message the parser delivers to OnMessage
	// (one that arrives compressed, once it is inflated), and for each text
	// message WriteMessage sends. nil means utf8.Valid. A function that
	// always returns true skips the check, as some other Go WebSocket
	// libraries do; a deployment that does so accepts what RFC 6455 section
	// 8.1 says to fail, so use it only for trusted peers. Close reasons and
	// NewPreparedMessage are validated with utf8.Valid either way. With a
	// FrameHandler, frames are not text messages and are not passed to it;
	// ValidateText on a dialer is DialerConfig.ValidateText.
	ValidateText func([]byte) bool
	Subprotocols []string
	// CheckOrigin decides whether a handshake request may open a WebSocket.
	// When it is nil, CheckSameOrigin decides: a request with no Origin
	// header, or whose Origin names the request's Host, is accepted, and a
	// browser page of another site is refused with 403 Forbidden. To accept
	// every origin, as before this default, set
	//
	//	CheckOrigin: func(*http.Request) bool { return true },
	//
	// knowing that a page of any site can then open a WebSocket carrying
	// the user's cookies. A non-nil CheckOrigin makes every handshake parse
	// into an *http.Request, which the default does not need.
	CheckOrigin func(*stdhttp.Request) bool
	// EnableCompression accepts a client's offer of permessage-deflate (RFC
	// 7692). Messages are then sent compressed, and a client may send its own
	// compressed. MaxMessageBytes bounds a message once decompressed.
	EnableCompression bool
	// PendingWriteLimit is how many bytes sent on a connection may wait to
	// go to the peer before WriteMessageNoWait reports above, and twice what
	// OnWritable waits for them to fall to; see Connection.OnWritable. Zero
	// means DefaultPendingWriteLimit. It paces only a writer that asks: what
	// WriteMessage sends is queued however much already waits.
	PendingWriteLimit int64
	// MaxWriteQueueBytes caps the bytes a connection's send queue may hold
	// that its socket has not taken: a send that would take the queue past
	// it is not queued, and the connection is closed with
	// fib.ErrSendQueueFull, as fib.Config.MaxWriteQueueBytes and
	// fib.Connection.SetWriteQueueLimit do, rather than letting a peer that
	// never reads grow the queue of a server that broadcasts or pushes to it
	// without bound. A message larger than the limit that the socket does
	// not take at once closes the connection too. Zero means the default,
	// twice MaxMessageBytes and no less than 4 MiB, which is set only on a
	// connection that has no limit yet, from the engine's
	// fib.Config.MaxWriteQueueBytes or an earlier SetWriteQueueLimit; a
	// value above zero is set whatever the connection had. Below zero, the
	// connection is left as it is. It applies to a connection whose
	// transport carries the WebSocket alone: one the ServerHandler serves
	// directly, or one upgraded through Upgrade over HTTP/1.1, and not one
	// upgraded over HTTP/2 or HTTP/3, whose connection carries other streams
	// and is bounded by its server. It is set before Handler.OnOpen, which
	// can change it through NetConn, or Tunnel().Conn() over HTTP/1.1.
	MaxWriteQueueBytes int64
	// HandshakeTimeout bounds how long a connection the ServerHandler serves
	// itself may take, from its accept, to complete its opening handshake:
	// one that has not by then is closed, so that a peer that connects and
	// sends nothing, or a request head a byte at a time, holds no
	// connection for long. Zero means DefaultHandshakeTimeout; below zero,
	// no limit. It is one timer for each connection while its handshake
	// lasts, and costs nothing once the WebSocket is open. A request
	// upgraded through Upgrade is bounded by its server's
	// http.Config.ReadHeaderTimeout instead.
	HandshakeTimeout time.Duration
	// Path, when not empty, is the one path a handshake may ask for: one for
	// any other, percent-decoded and without its query, is answered 404 Not
	// Found, whether it came to the ServerHandler itself or through Upgrade.
	// It is for a ServerHandler bound to a connection directly, with no HTTP
	// server to route its requests. Empty accepts every path.
	Path string
	HTTP epollhttp.Config
}

// DefaultHandshakeTimeout is the HandshakeTimeout of a Config that sets none,
// what an HTTP server's DefaultReadHeaderTimeout gives a request's header.
const DefaultHandshakeTimeout = epollhttp.DefaultReadHeaderTimeout

// DefaultPendingWriteLimit is the PendingWriteLimit of a Config or a
// DialerConfig that sets none, as much as an HTTP response's WriteNoWait lets
// wait.
const DefaultPendingWriteLimit = 64 << 10

// minDefaultWriteQueueBytes is the least a MaxWriteQueueBytes that is not
// set defaults to, whatever MaxMessageBytes is.
const minDefaultWriteQueueBytes = 4 << 20

// writeQueueLimit is a Config's or a DialerConfig's MaxWriteQueueBytes, made
// into what a connection is given when it opens.
type writeQueueLimit struct {
	// bytes is the limit, zero when the connection is to be left alone.
	bytes int64
	// explicit is set when the config named the limit, which then replaces
	// one the connection has, rather than being the default.
	explicit bool
}

// resolveWriteQueueLimit is the writeQueueLimit of configured, a
// MaxWriteQueueBytes, beside maxMessageBytes, the effective MaxMessageBytes.
func resolveWriteQueueLimit(configured, maxMessageBytes int64) writeQueueLimit {
	switch {
	case configured > 0:
		return writeQueueLimit{bytes: configured, explicit: true}
	case configured < 0:
		return writeQueueLimit{}
	}
	if maxMessageBytes > math.MaxInt64/2 {
		return writeQueueLimit{bytes: math.MaxInt64}
	}
	return writeQueueLimit{bytes: max(minDefaultWriteQueueBytes, 2*maxMessageBytes)}
}

// apply gives c the limit: the default only when c has none of its own yet.
func (l writeQueueLimit) apply(c *fib.Connection) {
	if l.bytes <= 0 || c == nil {
		return
	}
	if !l.explicit && c.WriteQueueLimit() > 0 {
		return
	}
	c.SetWriteQueueLimit(l.bytes)
}

func DefaultConfig() Config {
	return Config{MaxMessageBytes: 16 << 20, PendingWriteLimit: DefaultPendingWriteLimit,
		HandshakeTimeout: DefaultHandshakeTimeout, HTTP: epollhttp.DefaultConfig()}
}

type Handler interface {
	OnOpen(*Connection, *stdhttp.Request)
	// OnMessage payload is valid only for the duration of the callback. Copy it
	// before returning if it must be retained.
	OnMessage(*Connection, Opcode, []byte)
	OnClose(*Connection, uint16, string, error)
}

// FrameHandler is implemented by a Handler that takes a data message one
// frame at a time instead of waiting for the whole of it. OnMessage is then
// never called for Text or Binary: every frame of such a message reaches
// OnFrame instead, carrying the message's own opcode, never Continuation, and
// fin on the last frame of the message.
//
// Nothing is held between frames, so a peer may stream a message far larger
// than Config.MaxMessageBytes, which then bounds a single frame rather than
// the message, and a handler that only forwards or writes what arrives needs
// no buffer of its own. A message that arrives compressed is the exception:
// its frames cannot be inflated one by one, so it is reassembled and reaches
// OnFrame whole, with fin set.
//
// The payload is valid only for the duration of the callback.
type FrameHandler interface {
	OnFrame(c *Connection, opcode Opcode, fin bool, payload []byte)
}

// PingHandler is implemented by a Handler that handles pings itself. OnPing
// replaces the default reply, so it sends the pong itself, with
// Connection.Pong, if it wants one sent. A Handler that does not implement it
// has every ping answered with a pong carrying the same payload, as RFC 6455
// requires.
//
// The payload is valid only for the duration of the callback.
type PingHandler interface {
	OnPing(*Connection, []byte)
}

// PongHandler is implemented by a Handler that wants the pongs it receives,
// to measure round trips or to tell that a peer is alive. Without it pongs
// are discarded.
//
// The payload is valid only for the duration of the callback.
type PongHandler interface {
	OnPong(*Connection, []byte)
}

// HandlerFuncs implements Handler, PingHandler and PongHandler from whichever
// functions are set. A nil Ping keeps the default reply to pings, and a nil
// Pong discards pongs.
type HandlerFuncs struct {
	Open    func(*Connection, *stdhttp.Request)
	Message func(*Connection, Opcode, []byte)
	Close   func(*Connection, uint16, string, error)
	// Frame, when set, receives a data message frame by frame and Message is
	// not called for Text or Binary. See FrameHandler.
	Frame func(c *Connection, opcode Opcode, fin bool, payload []byte)
	// Ping replaces the default reply to a ping: it has to call
	// Connection.Pong itself for a pong to be sent.
	Ping func(*Connection, []byte)
	Pong func(*Connection, []byte)
}

func (h HandlerFuncs) OnOpen(c *Connection, r *stdhttp.Request) {
	if h.Open != nil {
		h.Open(c, r)
	}
}
func (h HandlerFuncs) OnMessage(c *Connection, opcode Opcode, data []byte) {
	if h.Message != nil {
		h.Message(c, opcode, data)
	}
}
func (h HandlerFuncs) OnClose(c *Connection, code uint16, reason string, err error) {
	if h.Close != nil {
		h.Close(c, code, reason, err)
	}
}
func (h HandlerFuncs) OnFrame(c *Connection, opcode Opcode, fin bool, payload []byte) {
	if h.Frame != nil {
		h.Frame(c, opcode, fin, payload)
	}
}
func (h HandlerFuncs) OnPing(c *Connection, payload []byte) {
	if h.Ping != nil {
		h.Ping(c, payload)
		return
	}
	_ = c.replyPing(payload)
}
func (h HandlerFuncs) OnPong(c *Connection, payload []byte) {
	if h.Pong != nil {
		h.Pong(c, payload)
	}
}

// frameHandler reports how handler takes the frames of a data message, and nil
// when it wants whole messages. A HandlerFuncs implements OnFrame whether or
// not its Frame is set, so it is asked for the field instead.
func frameHandler(handler Handler) FrameHandler {
	switch typed := handler.(type) {
	case HandlerFuncs:
		if typed.Frame == nil {
			return nil
		}
		return typed
	case *HandlerFuncs:
		if typed == nil || typed.Frame == nil {
			return nil
		}
		return typed
	case FrameHandler:
		return typed
	}
	return nil
}

// Connection is a WebSocket connection. Its write methods are safe to call
// from application goroutines.
type Connection struct {
	// conn is what the frames go through: the fib.Connection of a server or
	// client of this package's own, or the http.Tunnel of a request that
	// ServerHandler.Upgrade switched, on HTTP/1.1, HTTP/2 or HTTP/3.
	conn transport
	// settings is what the connection has in common with the others of its
	// ServerHandler or Dialer that chose the same subprotocol: that
	// subprotocol and the PendingWriteLimit. One pointer to them, rather
	// than a copy of each, keeps a server's connectionState within its size
	// class. Nil, as in a Connection a test makes, means no subprotocol and
	// DefaultPendingWriteLimit.
	settings   *connSettings
	closeState atomic.Pointer[connectionCloseState]
	closeSent  atomic.Bool
	// client marks the dialing side, whose frames must be masked.
	client bool
	// compress says permessage-deflate is in use, and windowBits bounds how
	// far back what this side sends may refer.
	compress   bool
	windowBits uint8
	// attachment is what SetAttachment set, boxed: a pointer takes half the
	// room an any would, which a server's connectionState has no more of,
	// and is read and set atomically, from any goroutine.
	attachment atomic.Pointer[any]
}

// connSettings is what the connections of a ServerHandler or a Dialer that
// chose the same subprotocol have in common.
type connSettings struct {
	subprotocol  string
	pendingLimit int64
	// validateText is Config.ValidateText or DialerConfig.ValidateText for the
	// connections sharing these settings; nil means utf8.Valid.
	validateText func([]byte) bool
}

// newConnSettings returns the settings of the connections of a handler or a
// dialer offering subprotocols: the first for those that chose none, then
// one for each of subprotocols in turn.
func newConnSettings(subprotocols []string, pendingLimit int64, validateText func([]byte) bool) []connSettings {
	settings := make([]connSettings, len(subprotocols)+1)
	for i := range settings {
		settings[i].pendingLimit = pendingLimit
		settings[i].validateText = validateText
		if i > 0 {
			settings[i].subprotocol = subprotocols[i-1]
		}
	}
	return settings
}

// settingsFor returns the element of settings for the subprotocol s, which
// the handshake chose from those settings were made with, or the first, for
// none, when s is empty.
func settingsFor(settings []connSettings, s string) *connSettings {
	if s != "" {
		for i := 1; i < len(settings); i++ {
			if settings[i].subprotocol == s {
				return &settings[i]
			}
		}
	}
	return &settings[0]
}

// transport is what a Connection sends its frames through, which a
// *fib.Connection and an *http.Tunnel both are.
type transport interface {
	SendParts(first, second []byte) error
	SendOwned(data []byte) error
	// SendShared sends a frame that other connections may be sending too,
	// which is never written into; see PreparedMessage.
	SendShared(data []byte) error
	CloseAfterSend()
	Close() error
}

var (
	errDataOpcode = errors.New("websocket: a message requires Text or Binary opcode")
	errCloseSent  = errors.New("websocket: close already sent")
)

// connectionCloseState is how a connection's end began: the close frame this
// end sent, or Abort, whose err OnClose then reports.
type connectionCloseState struct {
	code    uint16
	reason  string
	aborted bool
	err     error
}

// Subprotocol is the subprotocol the opening handshake chose, or "".
func (c *Connection) Subprotocol() string {
	if c.settings == nil {
		return ""
	}
	return c.settings.subprotocol
}

func (c *Connection) WriteMessage(opcode Opcode, payload []byte) error {
	if opcode != Text && opcode != Binary {
		return errDataOpcode
	}
	if opcode == Text && !c.validText(payload) {
		return ErrInvalidPayload
	}
	return c.writeFrame(opcode, payload)
}

// validText reports whether payload is valid UTF-8 text: the validator the
// connection's Config chose, or utf8.Valid when it chose none.
func (c *Connection) validText(payload []byte) bool {
	if c.settings != nil && c.settings.validateText != nil {
		return c.settings.validateText(payload)
	}
	return utf8.Valid(payload)
}

func (c *Connection) WriteText(text string) error {
	return c.WriteMessage(Text, []byte(text))
}

func (c *Connection) WriteBinary(payload []byte) error {
	return c.WriteMessage(Binary, payload)
}

// Ping sends a ping. The peer answers with a pong carrying the same payload,
// which reaches a PongHandler. The payload is at most 125 bytes.
func (c *Connection) Ping(payload []byte) error { return c.writeFrame(Ping, payload) }

// Pong sends a pong. Pongs are sent on their own only to answer pings, which
// the default handling already does, or as an unsolicited heartbeat.
func (c *Connection) Pong(payload []byte) error { return c.writeFrame(Pong, payload) }

// replyPing is the default answer to a ping. A connection that cannot even
// send a pong is closed, and replyPing reports false.
func (c *Connection) replyPing(payload []byte) bool {
	if err := c.Pong(payload); err != nil {
		c.conn.Close()
		return false
	}
	return true
}

func (c *Connection) Close(code uint16, reason string) error {
	if !validCloseCode(code) || !utf8.ValidString(reason) {
		return ErrInvalidPayload
	}
	payload := make([]byte, 2+len(reason))
	if len(payload) > 125 {
		return errors.New("websocket: close reason too long")
	}
	binary.BigEndian.PutUint16(payload, code)
	copy(payload[2:], reason)
	return c.sendClose(payload)
}

func (c *Connection) writeFrame(opcode Opcode, payload []byte) error {
	if c.closeSent.Load() {
		return errCloseSent
	}
	if c.compress && (opcode == Text || opcode == Binary) {
		compressor, compressed := compressMessage(payload, int(c.windowBits))
		err := c.sendFrame(opcode, compressed, true)
		compressor.release()
		return err
	}
	return c.sendFrame(opcode, payload, false)
}

// sendFrame frames payload for the peer. A server's frames go out as they are,
// with the header beside the payload rather than copied in front of it. A
// client has to mask every frame instead (RFC 6455 section 5.3), which
// sendMaskedFrame does. compressed sets RSV1, which marks a compressed
// message.
func (c *Connection) sendFrame(opcode Opcode, payload []byte, compressed bool) error {
	if c.client {
		return c.sendMaskedFrame(opcode, payload, compressed)
	}
	// The header stays on this stack only if nothing it is handed to can keep
	// it. A *fib.Connection writes it beside the payload and copies only what
	// the socket cannot take yet, which the compiler sees through a direct
	// call on every platform (TestServerWriteMessageAllocs holds it to that);
	// through the transport interface it cannot, so any other transport gets
	// a pooled copy instead.
	var header [maxFrameHeader]byte
	headerLen, err := frameHeader(header[:], opcode, len(payload))
	if err != nil {
		return err
	}
	if compressed {
		header[0] |= 0x40
	}
	if conn, ok := c.conn.(*fib.Connection); ok {
		return conn.SendParts(header[:headerLen], payload)
	}
	return sendPartsCopied(c.conn, header[:headerLen], payload)
}

// sendPartsCopied sends first and second through t with first copied into a
// pooled buffer, so that first itself does not escape.
func sendPartsCopied(t transport, first, second []byte) error {
	copied := bufferpool.Get(len(first))
	defer bufferpool.Put(copied)
	copy(copied, first)
	return t.SendParts(copied[:len(first)], second)
}

// sendMaskedFrame is sendFrame for a client, which has to mask every frame
// with a key the server cannot predict. Masking rewrites the payload, which is
// the caller's buffer and not this connection's to scramble, so the frame is
// built whole in a buffer from the pool and the header never leaves this
// frame. A connection with no layer takes the buffer over and gives it back
// once it has been written, as it does a layer's sealed output, so a client's
// steady sending allocates nothing (TestClientWriteMessageAllocs); a layer
// such as TLS seals the frame as it takes it, and any other transport copies
// what it keeps, so the buffer is free again once the send returns.
func (c *Connection) sendMaskedFrame(opcode Opcode, payload []byte, compressed bool) error {
	var header [maxFrameHeader]byte
	headerLen, err := frameHeader(header[:], opcode, len(payload))
	if err != nil {
		return err
	}
	if compressed {
		header[0] |= 0x40
	}
	frame := bufferpool.Get(headerLen + 4 + len(payload))
	copy(frame, header[:headerLen])
	frame[1] |= 0x80
	mask := frame[headerLen : headerLen+4]
	// RFC 6455 section 5.3 wants the key from a strong source of entropy.
	// crypto/rand.Read never fails: it crashes the program rather than
	// return an error.
	_, _ = rand.Read(mask)
	copy(frame[headerLen+4:], payload)
	applyMask(frame[headerLen+4:], mask)
	if conn, ok := c.conn.(*fib.Connection); ok && conn.Layer() == nil {
		return conn.SendRawPooled(frame)
	}
	err = c.conn.SendParts(frame, nil)
	bufferpool.Put(frame)
	return err
}

func (c *Connection) sendClose(payload []byte) error {
	if !c.closeSent.CompareAndSwap(false, true) {
		return nil
	}
	// Every caller hands over at most 125 bytes: Close checks the reason's
	// length, and the parser bounds a received close frame.
	code, reason := closePayload(payload)
	if !c.closeState.CompareAndSwap(nil, &connectionCloseState{code: code, reason: reason}) {
		// Abort got there first: nothing is sent once it has.
		return nil
	}
	if err := c.sendFrame(Close, payload, false); err != nil {
		return err
	}
	c.conn.CloseAfterSend()
	return nil
}

// connectionState is what a server keeps for each connection. Every
// connection of a server has one, so it is kept within 160 bytes on a 64-bit
// platform, a size class of its own: the parser holds the state of only some
// messages behind a pointer, and whether the handshake is done is read from
// websocket rather than kept beside it.
type connectionState struct {
	handshake *handshakeParser
	wsParser  Parser
	// websocket is the connection the handshake opened. Its conn is nil until
	// then.
	websocket Connection
}

// upgraded reports whether the opening handshake has completed.
func (s *connectionState) upgraded() bool { return s.websocket.conn != nil }

// openState is a connectionState whose opening handshake has completed and
// whose handler has had OnOpen, attached under a type of its own once it
// has: OnShutdown, which runs on the event loop, learns it from the
// attachment, which a worker writes atomically, rather than from websocket,
// which the worker fills in, and the state needs no room for it.
type openState connectionState

// stateOf returns c's connectionState, whether its handshake has completed
// or not, or nil.
func stateOf(c *fib.Connection) *connectionState {
	switch state := c.Attachment().(type) {
	case *openState:
		return (*connectionState)(state)
	case *connectionState:
		return state
	}
	return nil
}

type ServerHandler struct {
	config           Config
	settings         []connSettings
	handler          Handler
	frames           FrameHandler
	needsRequest     bool
	writeQueue       writeQueueLimit
	handshakeParsers sync.Pool
}

func NewHandler(handler Handler) *ServerHandler {
	return NewHandlerWithConfig(DefaultConfig(), handler)
}

func NewHandlerWithConfig(config Config, handler Handler) *ServerHandler {
	defaults := DefaultConfig()
	if config.MaxMessageBytes <= 0 {
		config.MaxMessageBytes = defaults.MaxMessageBytes
	}
	if config.PendingWriteLimit <= 0 {
		config.PendingWriteLimit = DefaultPendingWriteLimit
	}
	if config.HandshakeTimeout == 0 {
		config.HandshakeTimeout = DefaultHandshakeTimeout
	}
	// The handler's own copy, which the caller cannot change under it.
	config.Subprotocols = slices.Clone(config.Subprotocols)
	if config.HTTP.MaxHeaderBytes <= 0 {
		config.HTTP.MaxHeaderBytes = defaults.HTTP.MaxHeaderBytes
	}
	if config.HTTP.MaxBodyBytes <= 0 {
		config.HTTP.MaxBodyBytes = defaults.HTTP.MaxBodyBytes
	}
	if handler == nil {
		handler = HandlerFuncs{}
	}
	needsRequest := config.CheckOrigin != nil
	if !needsRequest {
		switch typed := handler.(type) {
		case HandlerFuncs:
			needsRequest = typed.Open != nil
		case *HandlerFuncs:
			needsRequest = typed == nil || typed.Open != nil
		default:
			needsRequest = true
		}
	}
	h := &ServerHandler{config: config, settings: newConnSettings(config.Subprotocols, config.PendingWriteLimit, config.ValidateText),
		handler: handler, frames: frameHandler(handler), needsRequest: needsRequest,
		writeQueue: resolveWriteQueueLimit(config.MaxWriteQueueBytes, config.MaxMessageBytes)}
	h.handshakeParsers.New = func() any {
		return &handshakeParser{maxHeaderBytes: config.HTTP.MaxHeaderBytes}
	}
	return h
}

func (h *ServerHandler) OnOpen(c *fib.Connection) {
	state := &connectionState{}
	if d := h.config.HandshakeTimeout; d > 0 {
		// The timer has to be stopped once the handshake completes, and the
		// state has no room for it beside the parser it takes only for a
		// handshake that arrives in pieces: the parser, from the pool,
		// carries it.
		state.handshake = h.handshakeParsers.Get().(*handshakeParser)
		state.handshake.timer = time.AfterFunc(d, func() { c.CloseWithError(errHandshakeTimeout) })
	}
	c.SetAttachment(state)
}

func (h *ServerHandler) OnData(c *fib.Connection, data []byte) {
	state := stateOf(c)
	if state == nil {
		h.OnOpen(c)
		state, _ = c.Attachment().(*connectionState)
	}
	if state.upgraded() {
		h.handleFrames(state, data)
		return
	}
	if !h.needsRequest && state.handshake.idle() {
		key, result, remainder, complete, err := h.validateMinimalHandshake(data)
		if err != nil {
			h.reject(c, nil, rejectStatus(err))
			return
		}
		if complete {
			h.upgrade(c, state, nil, key, result, remainder)
			return
		}
	}
	var request *stdhttp.Request
	var remainder []byte
	var complete bool
	var err error
	if state.handshake == nil {
		request, remainder, complete, err = parseCompleteHandshake(data, h.config.HTTP.MaxHeaderBytes)
		if !complete && err == nil {
			state.handshake = h.handshakeParsers.Get().(*handshakeParser)
			request, complete, err = state.handshake.Feed(data)
		}
	} else {
		request, complete, err = state.handshake.Feed(data)
	}
	if err != nil {
		h.reject(c, request, stdhttp.StatusBadRequest)
		return
	}
	if !complete {
		return
	}
	result, err := h.validateHandshake(request)
	if err != nil {
		h.reject(c, request, rejectStatus(err))
		return
	}
	key := []byte(request.Header.Get("Sec-Websocket-Key"))
	h.upgrade(c, state, request, key, result, remainder)
}

// handshakeResult is what the server agreed to in the opening handshake.
type handshakeResult struct {
	subprotocol string
	// extensions is the Sec-WebSocket-Extensions response, empty when no
	// extension is in use.
	extensions string
	deflate    deflateParams
}

// negotiateExtensions accepts what the server supports of the client's offers.
func (h *ServerHandler) negotiateExtensions(result *handshakeResult, offers []string) {
	if h.config.EnableCompression && len(offers) != 0 {
		result.extensions, result.deflate = acceptDeflateOffer(offers)
	}
}

func (h *ServerHandler) upgrade(c *fib.Connection, state *connectionState, request *stdhttp.Request, key []byte, result handshakeResult, remainder []byte) {
	if p := state.handshake; p != nil && p.timer != nil {
		if !p.timer.Stop() {
			// HandshakeTimeout ran out first, and is closing the connection.
			return
		}
		p.timer = nil
	}
	if err := sendHandshakeResponse(c, key, result); err != nil {
		c.Close()
		return
	}
	h.writeQueue.apply(c)
	compress := result.extensions != ""
	state.websocket = Connection{conn: c, settings: settingsFor(h.settings, result.subprotocol),
		compress: compress, windowBits: uint8(result.deflate.windowBits)}
	state.wsParser.maxMessageBytes = h.config.MaxMessageBytes
	state.wsParser.deflate = compress
	state.wsParser.contextTakeover = compress && result.deflate.peerContextTakeover
	state.wsParser.perFrame = h.frames != nil
	if state.handshake != nil && remainder == nil {
		remainder = state.handshake.TakeBuffered()
	}
	h.releaseHandshakeParser(state)
	if request != nil {
		if ap := c.RemoteAddrPort(); ap.IsValid() {
			request.RemoteAddr = ap.String()
		} else if addr := c.RemoteAddr(); addr != nil {
			request.RemoteAddr = addr.String()
		}
		h.handler.OnOpen(&state.websocket, request)
	}
	c.SetAttachment((*openState)(state))
	if len(remainder) != 0 {
		h.handleFrames(state, remainder)
	}
}

func (h *ServerHandler) handleFrames(state *connectionState, data []byte) {
	serveFrames(h.handler, h.frames, &state.websocket, &state.wsParser, data)
}

// serveFrames feeds bytes from the peer through parser and acts on every frame
// they complete: messages go to handler, or their frames to frames when it is
// not nil, pings are answered or handed to a PingHandler, pongs go to a
// PongHandler, and a close is echoed. Both ends of a connection run it; they
// differ only in the parser's direction and in whether ws masks what it sends.
//
// Nothing that arrives once ws has sent its Close is acted on: the
// connection closes behind that Close, and a reply to a frame after it, such
// as the pong to a ping, could not be sent, which the default ping handling
// answers by closing the connection at once, taking the queued Close with it.
// Over TLS each record is a call of its own, so a ping in the record after a
// Close arrives here after the Close has been answered.
func serveFrames(handler Handler, frames FrameHandler, ws *Connection, parser *Parser, data []byte) {
	defer parser.ReleaseBorrowed()
	for {
		if ws.closeSent.Load() {
			return
		}
		event, complete, err := parser.feedOneBorrowedSettings(data, ws.settings)
		data = nil
		if err != nil {
			closeParserError(ws, err)
			return
		}
		if !complete {
			return
		}
		switch event.Opcode {
		case Text, Binary:
			if frames != nil {
				frames.OnFrame(ws, event.Opcode, event.Fin, event.Payload)
			} else {
				handler.OnMessage(ws, event.Opcode, event.Payload)
			}
		case Ping:
			if pinged, ok := handler.(PingHandler); ok {
				pinged.OnPing(ws, event.Payload)
			} else if !ws.replyPing(event.Payload) {
				return
			}
		case Pong:
			if ponged, ok := handler.(PongHandler); ok {
				ponged.OnPong(ws, event.Payload)
			}
		case Close:
			_ = ws.sendClose(event.Payload)
			return
		}
	}
}

func closeParserError(ws *Connection, err error) {
	code := uint16(CloseProtocolError)
	if errors.Is(err, ErrMessageTooBig) {
		code = CloseMessageTooBig
	} else if errors.Is(err, ErrInvalidPayload) {
		code = CloseInvalidPayload
	}
	var payload [2]byte
	binary.BigEndian.PutUint16(payload[:], code)
	_ = ws.sendClose(payload[:])
}

func (h *ServerHandler) validateHandshake(request *stdhttp.Request) (handshakeResult, error) {
	if !h.pathAllowed(request) {
		return handshakeResult{}, errPathNotFound
	}
	var result handshakeResult
	var err error
	result.subprotocol, err = h.validateHandshakeRequest(request)
	if err != nil {
		return handshakeResult{}, err
	}
	h.negotiateExtensions(&result, request.Header.Values("Sec-Websocket-Extensions"))
	return result, nil
}

func (h *ServerHandler) validateHandshakeRequest(request *stdhttp.Request) (string, error) {
	if request.Method != stdhttp.MethodGet || request.ProtoMajor != 1 || request.ProtoMinor < 1 {
		return "", ErrProtocol
	}
	if !headerHasToken(request.Header, "Connection", "upgrade") ||
		!strings.EqualFold(strings.TrimSpace(request.Header.Get("Upgrade")), "websocket") ||
		request.Header.Get("Sec-Websocket-Version") != "13" {
		return "", ErrProtocol
	}
	key := request.Header.Get("Sec-Websocket-Key")
	// The length is checked first: Decode writes past a destination too
	// small for its input, so a longer key would panic.
	var decodedKey [16]byte
	if len(key) != base64.StdEncoding.EncodedLen(len(decodedKey)) {
		return "", ErrProtocol
	}
	n, err := base64.StdEncoding.Decode(decodedKey[:], []byte(key))
	if err != nil || n != len(decodedKey) {
		return "", ErrProtocol
	}
	if !h.checkOrigin(request) {
		return "", errOriginRejected
	}
	return h.selectSubprotocol(request)
}

// selectSubprotocol picks the first of the subprotocols request offers that
// the server supports, or none.
func (h *ServerHandler) selectSubprotocol(request *stdhttp.Request) (string, error) {
	for _, value := range request.Header.Values("Sec-Websocket-Protocol") {
		for len(value) != 0 {
			candidate, rest := nextHeaderToken(value)
			value = rest
			if candidate == "" {
				continue
			}
			if !validToken(candidate) {
				return "", ErrProtocol
			}
			for _, supported := range h.config.Subprotocols {
				if candidate == supported && validToken(supported) {
					return candidate, nil
				}
			}
		}
	}
	return "", nil
}

func (h *ServerHandler) validateMinimalHandshake(data []byte) ([]byte, handshakeResult, []byte, bool, error) {
	headerAt := bytes.Index(data, []byte("\r\n\r\n"))
	if headerAt < 0 {
		if len(data) > h.config.HTTP.MaxHeaderBytes {
			return nil, handshakeResult{}, nil, false, errHandshakeHeaderTooLarge
		}
		return nil, handshakeResult{}, nil, false, nil
	}
	headerEnd := headerAt + 4
	if headerEnd > h.config.HTTP.MaxHeaderBytes {
		return nil, handshakeResult{}, nil, false, errHandshakeHeaderTooLarge
	}
	lineEnd := bytes.Index(data[:headerAt], []byte("\r\n"))
	if lineEnd <= len("GET  HTTP/1.1") || !bytes.HasPrefix(data[:lineEnd], []byte("GET ")) ||
		!bytes.HasSuffix(data[:lineEnd], []byte(" HTTP/1.1")) {
		return nil, handshakeResult{}, nil, false, errMalformedHandshake
	}
	requestURI := data[len("GET ") : lineEnd-len(" HTTP/1.1")]
	if !validMinimalRequestURI(requestURI) {
		return nil, handshakeResult{}, nil, false, errMalformedHandshake
	}
	if h.config.Path != "" && !h.targetAllowed(requestURI) {
		return nil, handshakeResult{}, nil, false, errPathNotFound
	}

	var key, host, origin []byte
	var subprotocol string
	var offers []string
	hostSeen, connectionUpgrade, upgradeWebsocket, version13 := false, false, false, false
	origins := 0
	for offset := lineEnd + 2; offset < headerAt; {
		// The line ends at the latest at headerAt, and is not empty, since
		// headerAt is where the first empty line is.
		relativeEnd := bytes.Index(data[offset:headerAt+2], []byte("\r\n"))
		line := data[offset : offset+relativeEnd]
		offset += relativeEnd + 2
		colon := bytes.IndexByte(line, ':')
		if colon <= 0 || line[0] == ' ' || line[0] == '\t' || !validTokenBytes(line[:colon]) {
			return nil, handshakeResult{}, nil, false, errMalformedHandshake
		}
		name, value := line[:colon], trimOWS(line[colon+1:])
		if !validHeaderValue(value) {
			return nil, handshakeResult{}, nil, false, errMalformedHandshake
		}
		switch {
		case bytes.EqualFold(name, []byte("Host")):
			if hostSeen || len(value) == 0 {
				return nil, handshakeResult{}, nil, false, errMalformedHandshake
			}
			hostSeen, host = true, value
		case bytes.EqualFold(name, []byte("Connection")):
			connectionUpgrade = connectionUpgrade || byteHeaderHasToken(value, []byte("upgrade"))
		case bytes.EqualFold(name, []byte("Upgrade")):
			upgradeWebsocket = bytes.EqualFold(value, []byte("websocket"))
		case bytes.EqualFold(name, []byte("Sec-WebSocket-Version")):
			version13 = bytes.Equal(value, []byte("13"))
		case bytes.EqualFold(name, []byte("Sec-WebSocket-Key")):
			if key == nil {
				key = value
			}
		case bytes.EqualFold(name, []byte("Sec-WebSocket-Protocol")):
			selected, valid := h.selectMinimalSubprotocol(value)
			if !valid {
				return nil, handshakeResult{}, nil, false, ErrProtocol
			}
			if subprotocol == "" {
				subprotocol = selected
			}
		case bytes.EqualFold(name, []byte("Sec-WebSocket-Extensions")):
			if h.config.EnableCompression {
				offers = append(offers, string(value))
			}
		case len(name) == len("Origin") && bytes.EqualFold(name, []byte("Origin")):
			origins++
			origin = value
		case bytes.EqualFold(name, []byte("Content-Length")), bytes.EqualFold(name, []byte("Transfer-Encoding")):
			if len(value) != 0 {
				return nil, handshakeResult{}, nil, false, errMalformedHandshake
			}
		}
	}
	// The length is checked before decoding: Decode writes past a
	// destination too small for its input, so a longer key would panic.
	var decodedKey [16]byte
	n, decodeErr := 0, errMalformedHandshake
	if len(key) == 24 {
		n, decodeErr = base64.StdEncoding.Decode(decodedKey[:], key)
	}
	if !hostSeen || !connectionUpgrade || !upgradeWebsocket || !version13 ||
		decodeErr != nil || n != len(decodedKey) {
		return nil, handshakeResult{}, nil, false, ErrProtocol
	}
	// CheckOrigin is nil on this path: the default of CheckSameOrigin.
	if origins > 1 || origins == 1 && !sameOrigin(origin, host) {
		return nil, handshakeResult{}, nil, false, errOriginRejected
	}
	result := handshakeResult{subprotocol: subprotocol}
	h.negotiateExtensions(&result, offers)
	return key, result, data[headerEnd:], true, nil
}

func (h *ServerHandler) selectMinimalSubprotocol(value []byte) (string, bool) {
	for len(value) != 0 {
		candidate, rest := nextByteHeaderToken(value)
		value = rest
		if len(candidate) == 0 {
			continue
		}
		if !validTokenBytes(candidate) {
			return "", false
		}
		for _, supported := range h.config.Subprotocols {
			if validToken(supported) && bytes.Equal(candidate, []byte(supported)) {
				return supported, true
			}
		}
	}
	return "", true
}

func byteHeaderHasToken(value, token []byte) bool {
	for len(value) != 0 {
		candidate, rest := nextByteHeaderToken(value)
		if bytes.EqualFold(candidate, token) {
			return true
		}
		value = rest
	}
	return false
}

func nextByteHeaderToken(value []byte) (token, rest []byte) {
	if comma := bytes.IndexByte(value, ','); comma >= 0 {
		token, rest = value[:comma], value[comma+1:]
	} else {
		token = value
	}
	return trimOWS(token), rest
}

func validMinimalRequestURI(uri []byte) bool {
	if len(uri) == 0 || uri[0] != '/' {
		return false
	}
	for i, c := range uri {
		if c <= ' ' || c == 0x7f || c == '#' {
			return false
		}
		if c == '%' && (i+2 >= len(uri) || !isHex(uri[i+1]) || !isHex(uri[i+2])) {
			return false
		}
	}
	return true
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

// rejectStatus is the status a handshake refused for err is answered with:
// 403 Forbidden for an origin CheckOrigin refuses, 404 Not Found for a path
// other than Config.Path, 400 Bad Request otherwise.
func rejectStatus(err error) int {
	switch {
	case errors.Is(err, errOriginRejected):
		return stdhttp.StatusForbidden
	case errors.Is(err, errPathNotFound):
		return stdhttp.StatusNotFound
	}
	return stdhttp.StatusBadRequest
}

// pathAllowed reports whether request asks for Config.Path, or any path when
// it is empty.
func (h *ServerHandler) pathAllowed(request *stdhttp.Request) bool {
	return h.config.Path == "" || request.URL != nil && request.URL.Path == h.config.Path
}

// targetAllowed is pathAllowed for the request-target of a handshake read
// without making a request of it, which validMinimalRequestURI has checked:
// its path is compared as it is, and percent-decoded only if it has to be.
func (h *ServerHandler) targetAllowed(target []byte) bool {
	if query := bytes.IndexByte(target, '?'); query >= 0 {
		target = target[:query]
	}
	if bytes.IndexByte(target, '%') < 0 {
		return string(target) == h.config.Path
	}
	path, err := url.PathUnescape(string(target))
	return err == nil && path == h.config.Path
}

func (h *ServerHandler) reject(c *fib.Connection, request *stdhttp.Request, status int) {
	if request == nil {
		request = &stdhttp.Request{ProtoMajor: 1, ProtoMinor: 1, Header: make(stdhttp.Header)}
	}
	context := &epollhttp.Context{Conn: c, Request: request}
	_ = context.WriteResponse(epollhttp.Response{
		StatusCode: status,
		Header:     stdhttp.Header{"Content-Type": {"text/plain; charset=utf-8"}},
		Body:       []byte(stdhttp.StatusText(status) + "\n"),
		Close:      true,
	})
}

func (h *ServerHandler) OnPriorityData(*fib.Connection, []byte) {}

// OnShutdown ends the connection as its engine shuts down; see
// fib.Engine.Shutdown. An open WebSocket is sent a close frame with 1001
// (going away) and closes once it has gone, and one still in its opening
// handshake closes at once: it would be told to go away as soon as it
// opened. It runs on the event loop, and the close frame is sent from the
// engine's handler pool, since sending may wait on a layer such as TLS.
func (h *ServerHandler) OnShutdown(c *fib.Connection) {
	switch state := c.Attachment().(type) {
	case *openState:
		if ws := &state.websocket; !ws.closeSent.Load() {
			elsewhere(c, func() { _ = ws.Close(CloseGoingAway, "") })
		}
	case *connectionState:
		_ = c.Close()
	}
}

var _ fib.ShutdownHandler = (*ServerHandler)(nil)

// elsewhere runs fn on the engine's handler pool, or on a goroutine of its
// own once the engine has closed. The loop that serves c submits fn (see
// fib.Connection.Hand), since the caller may be running on that pool, which
// a task must not submit to.
func elsewhere(c *fib.Connection, fn func()) {
	if pool := c.Engine().HandlerPool(); pool == nil || !c.Hand(pool, fn) {
		go fn()
	}
}

func (h *ServerHandler) OnClose(c *fib.Connection, err error) {
	state := stateOf(c)
	c.SetAttachment(nil)
	if state == nil {
		return
	}
	h.releaseHandshakeParser(state)
	if state.upgraded() {
		code, reason, err := state.websocket.closeStatus(err)
		h.handler.OnClose(&state.websocket, code, reason, err)
	}
}

// closeStatus is what OnClose reports of a connection that ended with err:
// the code and reason of the close frame this end sent, which echoes the
// peer's when the peer closed first, or 1006 when the connection ended
// without a close handshake; and err, or what Abort was given instead.
func (c *Connection) closeStatus(err error) (uint16, string, error) {
	closeState := c.closeState.Load()
	if closeState == nil {
		return 1006, "", err
	}
	if closeState.aborted && closeState.err != nil {
		err = closeState.err
	}
	return closeState.code, closeState.reason, err
}

func (h *ServerHandler) releaseHandshakeParser(state *connectionState) {
	if state.handshake == nil {
		return
	}
	if timer := state.handshake.timer; timer != nil {
		timer.Stop()
		state.handshake.timer = nil
	}
	state.handshake.Reset()
	h.handshakeParsers.Put(state.handshake)
	state.handshake = nil
}

var handshakeResponsePrefix = []byte("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ")

func sendHandshakeResponse(c *fib.Connection, key []byte, result handshakeResult) error {
	var accept [28]byte
	websocketAccept(accept[:], key)
	subprotocol := result.subprotocol
	if subprotocol == "" && result.extensions == "" {
		var tail [32]byte
		copy(tail[:], accept[:])
		copy(tail[len(accept):], "\r\n\r\n")
		return c.SendParts(handshakeResponsePrefix, tail[:])
	}
	response := make([]byte, 0, len(handshakeResponsePrefix)+len(accept)+60+len(subprotocol)+len(result.extensions))
	response = append(response, handshakeResponsePrefix...)
	response = append(response, accept[:]...)
	if subprotocol != "" {
		response = append(response, "\r\nSec-WebSocket-Protocol: "...)
		response = append(response, subprotocol...)
	}
	if result.extensions != "" {
		response = append(response, "\r\nSec-WebSocket-Extensions: "...)
		response = append(response, result.extensions...)
	}
	response = append(response, "\r\n\r\n"...)
	return c.SendOwned(response)
}

func websocketAccept(dst, key []byte) {
	var challenge [24 + len(websocketGUID)]byte
	n := copy(challenge[:], key)
	copy(challenge[n:], websocketGUID)
	sum := sha1.Sum(challenge[:n+len(websocketGUID)])
	base64.StdEncoding.Encode(dst, sum[:])
}

func headerHasToken(header stdhttp.Header, name, token string) bool {
	for _, value := range header.Values(name) {
		for len(value) != 0 {
			candidate, rest := nextHeaderToken(value)
			value = rest
			if strings.EqualFold(candidate, token) {
				return true
			}
		}
	}
	return false
}

func nextHeaderToken(value string) (token, rest string) {
	if comma := strings.IndexByte(value, ','); comma >= 0 {
		token, rest = value[:comma], value[comma+1:]
	} else {
		token = value
	}
	return strings.TrimSpace(token), rest
}

func closePayload(payload []byte) (uint16, string) {
	if len(payload) < 2 {
		return CloseNormal, ""
	}
	return binary.BigEndian.Uint16(payload[:2]), string(payload[2:])
}

var _ fib.Handler = (*ServerHandler)(nil)
