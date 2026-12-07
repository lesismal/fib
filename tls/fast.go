package tls

import (
	"bytes"
	stdtls "crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"sync"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/bufferpool"
)

// Once crypto/tls has completed a handshake that settled on an AES-GCM or
// ChaCha20-Poly1305 suite of TLS 1.3 or 1.2, or an AES-CBC suite of TLS 1.2 or
// 1.1, the connection leaves it: the layer protects the connection's records
// itself, with record.go, and drops the crypto/tls Conn.
//
// crypto/tls does everything a record passes through one at a time and
// behind copies: the layer hands it ciphertext, it decrypts into a buffer of
// its own and copies the plaintext out, and on the way back it seals into
// another before the connection copies the record into its queue. Its Conn
// also keeps what the handshake left behind, buffers and state, for the life
// of the connection. Here a record is decrypted where the round read it and
// its plaintext handed on from there, and a send is sealed once, into a buffer
// the connection copies; what a connection keeps is its two directions' keys.
//
// The keys come from crypto/tls through Config.KeyLogWriter, the one way it
// hands them out: TLS 1.3's handshake and traffic secrets, and the master
// secret of TLS 1.2 and 1.1. The
// Handler gives crypto/tls a clone of its Config whose KeyLogWriter passes
// every line on to the Config's own and keeps the secrets of the connections
// it is serving, found in the Handler's registry by the client random their
// line names. A TLS 1.2 or 1.1 handshake that resumes a session logs no
// secret, and its connection stays with crypto/tls.
//
// The client chooses the random, and a line names no connection but by it,
// so a client may send the random of another connection it saw on the wire,
// and crypto/tls logs that client's secrets under it. Nothing is trusted to
// the random alone. Every connection is filed under its random as soon as
// crypto/tls has read it, however the ClientHello was cut into records, so
// that two connections with one random are both marked; a line for a label
// the connection has already had marks it too, since crypto/tls logs each
// once per connection, and so does a label of the other protocol version.
// And the keys must prove themselves on the connection's own records: under
// TLS 1.2 and 1.1 each side's Finished, under TLS 1.3 every protected record
// of the handshake, of which each side sends at least its Finished under the
// handshake secrets, and then any under the traffic secrets.
//
// Where the two directions' sequence numbers stand when the handshake ends
// is found the same way the peer will check them: the records crypto/tls
// wrote and read during the handshake are kept, and those that authenticate
// under the keys that follow it are counted. For TLS 1.3 that is the session
// tickets a server sends in its first flight; for TLS 1.2 and 1.1, each
// side's Finished.
//
// Anything else stays with crypto/tls: another suite or version, a server
// Config with GetConfigForClient, whose Config would log the keys instead, a
// client Config with a ClientSessionCache, which would need the tickets
// crypto/tls no longer reads, or with renegotiation. So does a connection
// whose keys did not arrive, or whose counts are not what the protocol says.

// fastConfig is the Config crypto/tls runs a handshake with when the
// connection may leave it afterwards, and the registry its key log files
// secrets in, or nil when it may not.
func fastConfig(config *stdtls.Config, client bool) (*stdtls.Config, *registry) {
	if config == nil || (config.MaxVersion != 0 && config.MaxVersion < stdtls.VersionTLS11) {
		return nil, nil
	}
	if client {
		if config.ClientSessionCache != nil || config.Renegotiation != stdtls.RenegotiateNever {
			return nil, nil
		}
	} else if config.GetConfigForClient != nil {
		return nil, nil
	}
	reg := &registry{m: make(map[[32]byte]*capture)}
	clone := config.Clone()
	clone.KeyLogWriter = keyLogWriter{next: config.KeyLogWriter, reg: reg}
	return clone, reg
}

// registry finds a Handler's captures by their client random, for its key
// log. Each Handler has its own, so that a client and a server in one
// process, which name a connection by the same random, keep apart.
type registry struct {
	sync.Mutex
	m map[[32]byte]*capture
}

// capture collects, while crypto/tls runs a handshake, what the layer needs to
// take the connection over from it. crypto/tls reads, writes and logs keys for
// a connection on the goroutine that runs its handshake, so only mu's holders
// elsewhere, the key log, need a lock.
type capture struct {
	client bool
	reg    *registry

	// written and read are every byte crypto/tls wrote and read.
	written []byte
	read    []byte

	// random is the client random, which names the connection's lines in the
	// key log, once registered says it has been found.
	random     [32]byte
	registered bool

	mu sync.Mutex
	// The secrets from the key log: TLS 1.3's two handshake and two traffic
	// secrets, or TLS 1.2's master secret, and logged the labels their lines
	// had. conflict marks a client random another connection in the registry
	// already had, or a label logged twice, whose lines cannot be told apart.
	clientHandshake []byte
	serverHandshake []byte
	clientSecret    []byte
	serverSecret    []byte
	master          []byte
	logged          uint8
	conflict        bool
}

// The key log labels a capture keeps, as bits of capture.logged.
const (
	loggedMaster uint8 = 1 << iota
	loggedClientHandshake
	loggedServerHandshake
	loggedClientTraffic
	loggedServerTraffic

	// logged13 is what a TLS 1.3 handshake logs, and loggedMaster alone what
	// a TLS 1.2 or 1.1 one does.
	logged13 = loggedClientHandshake | loggedServerHandshake | loggedClientTraffic | loggedServerTraffic
)

// wrote records what crypto/tls wrote, and a client's random from its
// ClientHello.
func (c *capture) wrote(p []byte) {
	c.written = bufferpool.Append(c.written, p)
	if c.client {
		c.register(c.written)
	}
}

// readBytes records what crypto/tls read, and a server's client random from
// the ClientHello.
func (c *capture) readBytes(p []byte) {
	c.read = bufferpool.Append(c.read, p)
	if !c.client {
		c.register(c.read)
	}
}

// register files c under the client random once stream holds the ClientHello
// that carries it.
func (c *capture) register(stream []byte) {
	if c.registered {
		return
	}
	random, ok := helloRandom(stream, 1)
	if !ok {
		return
	}
	c.random, c.registered = random, true
	c.reg.Lock()
	if other, taken := c.reg.m[random]; taken {
		other.mu.Lock()
		other.conflict = true
		other.mu.Unlock()
		c.conflict = true
	} else {
		c.reg.m[random] = c
	}
	c.reg.Unlock()
}

// release gives up what the capture holds.
func (c *capture) release() {
	if c.registered {
		c.reg.Lock()
		if c.reg.m[c.random] == c {
			delete(c.reg.m, c.random)
		}
		c.reg.Unlock()
	}
	bufferpool.Put(c.written)
	bufferpool.Put(c.read)
	c.written, c.read = nil, nil
}

// helloRandom finds, in a stream of records, the random of the first
// handshake message, which must be of hsType, 1 for ClientHello or 2 for
// ServerHello. The messages are read from the bodies of the handshake records
// strung together, as crypto/tls reads them, so that a hello cut into records
// of any size is found once enough of it has arrived; records of other types
// between them are passed over. A ServerHello that is a HelloRetryRequest is
// passed over for the real one behind it; a ClientHello sent again after one
// keeps its random. Only the first message counts because a TLS 1.2 Finished
// is a handshake record too, whose encrypted body, a CBC one's random IV in
// particular, may start with hsType.
func helloRandom(stream []byte, hsType byte) (random [32]byte, ok bool) {
	// Each message's type, three bytes of length and two of version, then
	// the random.
	const prefix = 4 + 2 + 32
	var msg [prefix]byte
	for at := 0; ; {
		if !handshakeBytes(stream, at, msg[:]) || msg[0] != hsType {
			return [32]byte{}, false
		}
		copy(random[:], msg[6:])
		if hsType != 2 || random != helloRetryRandom {
			return random, true
		}
		at += 4 + (int(msg[1])<<16 | int(msg[2])<<8 | int(msg[3]))
	}
}

// handshakeBytes fills p with the bytes from offset at of the handshake
// messages in stream, the bodies of its handshake records strung together,
// and reports whether stream holds that many.
func handshakeBytes(stream []byte, at int, p []byte) bool {
	n := 0
	for n < len(p) && len(stream) >= recordHeaderLen {
		size := recordHeaderLen + int(binary.BigEndian.Uint16(stream[3:5]))
		// What has arrived of a record not yet whole is final too.
		size = min(size, len(stream))
		record := stream[:size]
		stream = stream[size:]
		if record[0] != recordTypeHandshake {
			continue
		}
		body := record[recordHeaderLen:]
		if at >= len(body) {
			at -= len(body)
			continue
		}
		n += copy(p[n:], body[at:])
		at = 0
	}
	return n == len(p)
}

// helloRetryRandom is the random of a ServerHello that is a HelloRetryRequest
// (RFC 8446 section 4.1.3).
var helloRetryRandom = [32]byte{
	0xcf, 0x21, 0xad, 0x74, 0xe5, 0x9a, 0x61, 0x11, 0xbe, 0x1d, 0x8c, 0x02, 0x1e, 0x65, 0xb8, 0x91,
	0xc2, 0xa2, 0x11, 0x16, 0x7a, 0xbb, 0x8c, 0x5e, 0x07, 0x9e, 0x09, 0xe2, 0xc8, 0xa8, 0x33, 0x9c,
}

// keyLogWriter keeps the secrets crypto/tls logs for the connections reg is
// capturing, and passes every line on to next.
type keyLogWriter struct {
	next io.Writer
	reg  *registry
}

func (w keyLogWriter) Write(line []byte) (int, error) {
	w.keep(line)
	if w.next != nil {
		return w.next.Write(line)
	}
	return len(line), nil
}

// keep parses a line of the NSS key log format crypto/tls writes, "LABEL
// <client random> <secret>", in hex.
func (w keyLogWriter) keep(line []byte) {
	var fields [3][]byte
	n := 0
	for start, i := 0, 0; i <= len(line) && n < 3; i++ {
		if i == len(line) || line[i] == ' ' || line[i] == '\n' {
			if i > start {
				fields[n] = line[start:i]
				n++
			}
			start = i + 1
		}
	}
	if n != 3 || hex.DecodedLen(len(fields[1])) != 32 {
		return
	}
	var random [32]byte
	if _, err := hex.Decode(random[:], fields[1]); err != nil {
		return
	}
	secret := make([]byte, hex.DecodedLen(len(fields[2])))
	if _, err := hex.Decode(secret, fields[2]); err != nil {
		return
	}
	w.reg.Lock()
	c := w.reg.m[random]
	w.reg.Unlock()
	if c == nil {
		return
	}
	var bit uint8
	var into *[]byte
	switch string(fields[0]) {
	case "CLIENT_HANDSHAKE_TRAFFIC_SECRET":
		bit, into = loggedClientHandshake, &c.clientHandshake
	case "SERVER_HANDSHAKE_TRAFFIC_SECRET":
		bit, into = loggedServerHandshake, &c.serverHandshake
	case "CLIENT_TRAFFIC_SECRET_0":
		bit, into = loggedClientTraffic, &c.clientSecret
	case "SERVER_TRAFFIC_SECRET_0":
		bit, into = loggedServerTraffic, &c.serverSecret
	case "CLIENT_RANDOM":
		bit, into = loggedMaster, &c.master
	default:
		return
	}
	c.mu.Lock()
	if c.logged&bit != 0 {
		// crypto/tls logs each label once per connection: another
		// connection has logged under this one's random, and which line
		// is whose cannot be told. The first is kept, but none is used.
		c.conflict = true
	} else {
		c.logged |= bit
		*into = secret
	}
	c.mu.Unlock()
}

// takeOver moves an established connection off crypto/tls if it can, and
// reports whether it did. It runs on the handshake's worker once the
// handshake has completed, before anything is sent or read past it.
func (t *layer) takeOver() bool {
	c := t.capture
	t.capture = nil
	if c == nil {
		return false
	}
	defer c.release()
	c.mu.Lock()
	conflict, logged, master := c.conflict, c.logged, c.master
	clientHandshake, serverHandshake := c.clientHandshake, c.serverHandshake
	clientSecret, serverSecret := c.clientSecret, c.serverSecret
	c.mu.Unlock()
	if conflict {
		return false
	}
	state := t.conn.ConnectionState()
	if state.ECHAccepted {
		// crypto/tls logs under the inner ClientHello's random, which is not
		// the one the connection was filed under.
		return false
	}
	s, ok := lookupSuite(state.Version, state.CipherSuite)
	if !ok {
		return false
	}
	var client, server *recordKeys
	var err error
	if state.Version == stdtls.VersionTLS13 {
		if logged != logged13 {
			return false
		}
		if client, err = newKeys13(s, s.hash, clientSecret); err != nil {
			return false
		}
		if server, err = newKeys13(s, s.hash, serverSecret); err != nil {
			return false
		}
		var clientHS, serverHS *recordKeys
		if clientHS, err = newKeys13(s, s.hash, clientHandshake); err != nil {
			return false
		}
		if serverHS, err = newKeys13(s, s.hash, serverHandshake); err != nil {
			return false
		}
		rx, tx, rxHS, txHS := client, server, clientHS, serverHS
		if c.client {
			rx, tx, rxHS, txHS = server, client, serverHS, clientHS
		}
		var rxOK, txOK bool
		rx.seq, rxOK = sealedCount13(c.read, rxHS, rx)
		tx.seq, txOK = sealedCount13(c.written, txHS, tx)
		if !rxOK || !txOK {
			return false
		}
		return t.leave(state, rx, tx)
	}
	serverHello := c.written
	if c.client {
		serverHello = c.read
	}
	serverRandom, ok := helloRandom(serverHello, 2)
	if logged != loggedMaster || !ok {
		return false
	}
	if client, server, err = newKeysFromMaster(state.Version, s, master, c.random[:], serverRandom[:]); err != nil {
		return false
	}
	rx, tx := client, server
	if c.client {
		rx, tx = server, client
	}
	rx.seq = sealedCount(c.read, rx)
	tx.seq = sealedCount(c.written, tx)
	if rx.seq != 1 || tx.seq != 1 {
		// Each side's Finished, and nothing else, goes under the keys a TLS
		// 1.2 or 1.1 handshake ends with.
		return false
	}
	return t.leave(state, rx, tx)
}

// leave moves the connection off crypto/tls onto rx and tx.
func (t *layer) leave(state stdtls.ConnectionState, rx, tx *recordKeys) bool {
	// TLSUnique points into the Conn, which it would keep alive.
	state.TLSUnique = bytes.Clone(state.TLSUnique)
	t.state = &state
	t.rx, t.tx = rx, tx
	if droppedConn != nil {
		droppedConn(t.conn)
	}
	t.conn = nil
	return true
}

// sealedCount is how many of the records in stream, in order, authenticate
// under k at the sequence numbers that follow from zero. For TLS 1.2 only the
// records after the ChangeCipherSpec are candidates, for TLS 1.3 only those
// that look like application data, which every protected record does; a TLS
// 1.3 handshake is checked more closely, by sealedCount13.
func sealedCount(stream []byte, k *recordKeys) uint64 {
	var n uint64
	changed := false
	for len(stream) >= recordHeaderLen {
		size := recordHeaderLen + int(binary.BigEndian.Uint16(stream[3:5]))
		if size > len(stream) {
			break
		}
		record := stream[:size]
		stream = stream[size:]
		typ := record[0]
		if typ == recordTypeChangeCipherSpec {
			changed = true
			continue
		}
		if k.tls13() && typ != recordTypeApplicationData || !k.tls13() && !changed {
			continue
		}
		if k.authenticates(record, n) {
			n++
		}
	}
	return n
}

// sealedCount13 checks that every protected record in a TLS 1.3 stream, in
// order, authenticates: first at least one under hs, the keys of the
// handshake, then any under traffic, each at the sequence numbers that follow
// from zero; and reports how many came under traffic. A record that does
// neither, or one cut short, means the keys are not the connection's.
func sealedCount13(stream []byte, hs, traffic *recordKeys) (uint64, bool) {
	var handshake, n uint64
	for len(stream) > 0 {
		if len(stream) < recordHeaderLen {
			return 0, false
		}
		size := recordHeaderLen + int(binary.BigEndian.Uint16(stream[3:5]))
		if size > len(stream) {
			return 0, false
		}
		record := stream[:size]
		stream = stream[size:]
		if record[0] != recordTypeApplicationData {
			continue
		}
		switch {
		case n == 0 && hs.authenticates(record, handshake):
			handshake++
		case handshake > 0 && traffic.authenticates(record, n):
			n++
		default:
			return 0, false
		}
	}
	return n, handshake > 0
}

// droppedConn, set by tests, sees each Conn a connection leaves.
var droppedConn func(*stdtls.Conn)

// maxUselessRecords bounds the records in a row that carry no application
// data, as crypto/tls does, so that a peer cannot keep the connection busy
// with them.
const maxUselessRecords = 16

// drainFast decrypts the records in what was collected during the handshake
// and in the round's bytes and hands their plaintext to handler. The caller
// holds readMu.
func (t *layer) drainFast(handler fib.Handler) {
	t.mu.Lock()
	in, src := t.in[t.inHead:], t.src
	t.mu.Unlock()
	ok := true
	if len(in) > 0 {
		ok = t.openStream(handler, in)
		t.mu.Lock()
		t.releaseInLocked()
		t.mu.Unlock()
	}
	if ok && len(src) > 0 {
		t.openStream(handler, src)
	}
	t.mu.Lock()
	t.src = nil
	t.mu.Unlock()
}

// openStream decrypts the records in data, which it may overwrite, keeping
// the start of one data ends before in pend. It reports false once the
// connection has failed or closed.
func (t *layer) openStream(handler fib.Handler, data []byte) bool {
	maxSize := recordHeaderLen + t.rx.maxBody()
	for len(data) > 0 {
		if t.dropsInput() {
			return false
		}
		var record []byte
		pending := len(t.pend) > 0 || len(data) < recordHeaderLen
		if pending {
			if need := recordHeaderLen - len(t.pend); need > 0 {
				k := min(need, len(data))
				t.pend = bufferpool.Append(t.pend, data[:k])
				data = data[k:]
				if len(t.pend) < recordHeaderLen {
					return true
				}
			}
			size := recordHeaderLen + int(binary.BigEndian.Uint16(t.pend[3:5]))
			if size > maxSize {
				t.fail(alertRecordOverflow)
				return false
			}
			k := min(size-len(t.pend), len(data))
			t.pend = bufferpool.Append(t.pend, data[:k])
			data = data[k:]
			if len(t.pend) < size {
				return true
			}
			record = t.pend
		} else {
			size := recordHeaderLen + int(binary.BigEndian.Uint16(data[3:5]))
			if size > maxSize {
				t.fail(alertRecordOverflow)
				return false
			}
			if len(data) < size {
				t.pend = bufferpool.Append(t.pend, data)
				return true
			}
			record, data = data[:size], data[size:]
		}
		ok := t.openRecord(handler, record)
		if pending {
			bufferpool.Put(t.pend)
			t.pend = nil
		}
		if !ok {
			return false
		}
	}
	return true
}

// dropsInput reports whether what is left of the input goes undelivered: once
// the connection has closed, unless the handshake's worker is still
// delivering what arrived with the handshake, which the peer sent before it
// closed and which the close leaves in place until then.
func (t *layer) dropsInput() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed && !t.settling
}

// openRecord decrypts one record and acts on it.
func (t *layer) openRecord(handler fib.Handler, record []byte) bool {
	typ, plain, alert, ok := t.rx.open(record)
	if !ok {
		t.fail(alert)
		return false
	}
	if t.rx.tls13() && typ != recordTypeHandshake && len(t.hsBuf) > 0 {
		// A handshake message split across records must not have other
		// records between its parts.
		t.fail(alertUnexpectedMessage)
		return false
	}
	switch typ {
	case recordTypeApplicationData:
		if len(plain) > 0 {
			t.useless = 0
			handler.OnData(t.c, plain)
			return true
		}
	case recordTypeAlert:
		if !t.handleAlert(plain) {
			return false
		}
	case recordTypeHandshake:
		if !t.handlePostHandshake(plain) {
			return false
		}
	default:
		t.fail(alertUnexpectedMessage)
		return false
	}
	if t.useless++; t.useless > maxUselessRecords {
		t.fail(alertUnexpectedMessage)
		return false
	}
	return true
}

// handleAlert acts on an alert the peer sent.
func (t *layer) handleAlert(data []byte) bool {
	if len(data) != 2 {
		t.fail(alertUnexpectedMessage)
		return false
	}
	if data[1] == alertCloseNotify {
		// The peer has finished cleanly.
		t.c.CloseWithError(io.EOF)
		return false
	}
	if !t.rx.tls13() && data[0] == alertLevelWarning {
		return true
	}
	err := &net.OpError{Op: "remote error", Err: stdtls.AlertError(data[1])}
	// The peer hangs up after its alert, often in the same read.
	t.failWith(err)
	t.c.CloseWithError(err)
	return false
}

// handlePostHandshake acts on the handshake messages that follow the
// handshake: TLS 1.3's KeyUpdate, and the session tickets a server sends a
// client, which this client does not keep; see fastConfig. A TLS 1.2 peer
// that sends one is asking to renegotiate, which is refused.
func (t *layer) handlePostHandshake(data []byte) bool {
	if !t.rx.tls13() {
		t.fail(alertNoRenegotiation)
		return false
	}
	t.hsBuf = bufferpool.Append(t.hsBuf, data)
	for len(t.hsBuf) >= 4 {
		size := 4 + (int(t.hsBuf[1])<<16 | int(t.hsBuf[2])<<8 | int(t.hsBuf[3]))
		if size > 4+maxPlaintext*4 {
			t.fail(alertUnexpectedMessage)
			return false
		}
		if len(t.hsBuf) < size {
			return true
		}
		msg := t.hsBuf[:size]
		rest := len(t.hsBuf) - size
		switch {
		case msg[0] == typeNewSessionTicket && t.client:
			if t.sink != nil {
				if herr := t.sink.store(msg[:size]); herr != nil {
					t.fail(herr.alert)
					return false
				}
			}
		case msg[0] == typeKeyUpdate:
			// A KeyUpdate ends its record, since the next one is under the
			// new keys.
			if size != 5 || msg[4] > 1 || rest != 0 {
				t.fail(alertUnexpectedMessage)
				return false
			}
			requested := msg[4] == 1
			next, err := t.rx.next()
			if err != nil {
				t.fail(alertUnexpectedMessage)
				return false
			}
			t.rx = next
			if requested && !t.updateWriteKeys() {
				return false
			}
		default:
			t.fail(alertUnexpectedMessage)
			return false
		}
		t.hsBuf = t.hsBuf[:copy(t.hsBuf, t.hsBuf[size:])]
	}
	if len(t.hsBuf) == 0 {
		bufferpool.Put(t.hsBuf)
		t.hsBuf = nil
	}
	return true
}

// updateWriteKeys answers a KeyUpdate that asked for ours to be updated: a
// KeyUpdate of our own, not asking for one back, under the current keys, and
// the new keys from then on.
func (t *layer) updateWriteKeys() bool {
	t.wmu.Lock()
	defer t.wmu.Unlock()
	if t.ktls == ktlsOn {
		t.rekeyOwed = true
		return t.kernelRekeyLocked() == nil
	}
	if err := t.sealSendLocked(recordTypeHandshake, []byte{typeKeyUpdate, 0, 0, 1, 0}, nil); err != nil {
		t.c.CloseWithError(err)
		return false
	}
	next, err := t.tx.next()
	if err != nil {
		t.c.CloseWithError(err)
		return false
	}
	t.tx = next
	return true
}

// fail answers a record the connection cannot go on from with alert, and
// closes it. The alert is flushed first, since a close drops what is still
// queued.
func (t *layer) fail(alert uint8) {
	err := &net.OpError{Op: "local error", Err: stdtls.AlertError(alert)}
	t.failWith(err)
	t.wmu.Lock()
	_ = t.sealSendLocked(recordTypeAlert, []byte{alertLevelError, alert}, nil)
	t.wmu.Unlock()
	_ = t.c.Flush()
	t.c.CloseWithError(err)
}

var errSequenceExhausted = errors.New("fib: tls sequence number exhausted")

// sealSendLocked seals first followed by second into records of typ and sends
// them. The caller holds wmu.
func (t *layer) sealSendLocked(typ byte, first, second []byte) error {
	if len(t.held) > 0 {
		if err := t.releaseHeldLocked(); err != nil {
			return err
		}
	}
	return t.sealSendWith(t.tx, typ, first, second)
}

// heldSize is the capacity held starts with: about what a round of small
// replies fills, so that it seldom moves up a class as they come.
const heldSize = 4 << 10

// holdLocked keeps what a send on a corked connection carries, to be sealed
// with the rest of the round's sends into one record when the cork comes off:
// sealed one by one, h2's responses to a burst of requests took a record
// each, with its seal, its 22 bytes of overhead and an item of its own in the
// connection's queue, where h2c's were copied into one buffer. What would
// take held past a record is sealed at once instead, behind what was held,
// so the layer holds at most a record's plaintext. The caller holds wmu.
func (t *layer) holdLocked(first, second []byte) error {
	if len(t.held)+len(first)+len(second) > maxPlaintext {
		return t.sealSendLocked(recordTypeApplicationData, first, second)
	}
	if t.held == nil {
		t.held = bufferpool.Get(heldSize)[:0]
	}
	t.held = bufferpool.Join(t.held, first, second)
	return nil
}

// releaseHeldLocked seals what held keeps and sends it. The caller holds wmu.
func (t *layer) releaseHeldLocked() error {
	held := t.held
	t.held = nil
	err := t.sealSendWith(t.tx, recordTypeApplicationData, held, nil)
	bufferpool.Put(held)
	return err
}

// ReleaseCorked sends what the layer held while the connection was corked;
// see fib.CorkHolder.
func (t *layer) ReleaseCorked() {
	t.wmu.Lock()
	defer t.wmu.Unlock()
	if len(t.held) == 0 {
		return
	}
	if t.failed {
		bufferpool.Put(t.held)
		t.held = nil
		return
	}
	if err := t.releaseHeldLocked(); err != nil {
		t.c.CloseWithError(err)
	}
}

// dropHeld gives back what the layer held for a connection that closed
// before its cork came off.
func (t *layer) dropHeld() {
	t.wmu.Lock()
	bufferpool.Put(t.held)
	t.held = nil
	t.wmu.Unlock()
}

// sealSendWith is sealSendLocked under the keys given, or hands the record
// to the kernel to seal where it has taken the sealing over.
func (t *layer) sealSendWith(keys *recordKeys, typ byte, first, second []byte) error {
	if t.ktls == ktlsUntried && typ == recordTypeApplicationData && keys == t.tx {
		t.kernelBeforeSendLocked()
	}
	if t.ktls == ktlsOn {
		return t.kernelSendLocked(typ, first, second)
	}
	overhead := keys.overhead()
	for {
		n := len(first) + len(second)
		size := sealedSize(n, overhead)
		// One more record than n alone needs: where the buffer is cut
		// short, its last record is too.
		if keys.seq > ^uint64(0)-uint64(size/(maxPlaintext+overhead)+2) {
			return errSequenceExhausted
		}
		size = sealBufferSize(size)
		buf := bufferpool.Get(size)[:0]
		for {
			take := min(maxPlaintext, size-len(buf)-overhead)
			a := first[:min(len(first), take)]
			b := second[:min(len(second), take-len(a))]
			var err error
			if buf, err = keys.seal(buf, typ, a, b); err != nil {
				bufferpool.Put(buf)
				return err
			}
			first, second = first[len(a):], second[len(b):]
			if len(first)+len(second) == 0 || size-len(buf) <= overhead {
				break
			}
		}
		// The connection takes the sealed records over, rather than copying
		// them into its queue while it is corked.
		if err := t.c.SendRawPooled(buf); err != nil || len(first)+len(second) == 0 {
			return err
		}
	}
}

// sealedSize is how many bytes n bytes of plaintext take sealed, in records
// of maxPlaintext with overhead each.
func sealedSize(n, overhead int) int {
	return n + max(1, (n+maxPlaintext-1)/maxPlaintext)*overhead
}

// sealBufferSize is how much of size bytes of records to seal into one buffer
// from the pool. The buffer waits in the connection's queue, whole, until the
// socket has taken all of it, so one just past a size class, half of whose
// next class it would leave empty, holds the class below instead, its last
// record cut short to fit, and the rest goes in a buffer of its own: a
// proxied 64 KiB read, framed for HTTP/2 and sealed, was 65.7 KB in a 128 KiB
// buffer.
func sealBufferSize(size int) int {
	class := bufferpool.Align(size)
	if half := class / 2; size-half < class/4 && half >= 4*maxPlaintext {
		return half
	}
	return size
}

var _ fib.CorkHolder = (*layer)(nil)
