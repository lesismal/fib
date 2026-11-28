package core

import (
	"sync"
	"sync/atomic"
)

// HoldReason says whose hold HoldReadsFor sets or lifts. Each reason is a
// hold of its own, and the connection reads only while none is set, so that
// one holder letting go never lifts another's hold.
type HoldReason uint8

const (
	// HoldApp is the application's hold, the one HoldReads sets.
	HoldApp HoldReason = iota
	// HoldRelay is a relay's hold, which Relay sets on the side whose peer
	// has more than its watermark still to send. A relay built by hand
	// uses it too, so that its release never lifts a hold the application
	// set for reasons of its own, as the one hold of HoldReads would.
	HoldRelay
)

// DefaultRelayWatermark is RelayConfig.Watermark's default: how much may wait
// to go to one side of a Relay before the other side's reads are held.
const DefaultRelayWatermark = 64 << 10

// RelaySide is one side of a Relay: what it sends to, holds and closes. A
// *Connection is one, and so is a *http.Tunnel, over HTTP/1.1, HTTP/2 and
// HTTP/3 alike; anything else that can tell when its backlog has drained,
// such as a WebSocket sending each piece as a message, can be wrapped as
// one.
type RelaySide interface {
	// Send sends data, which the caller may reuse once it returns. An error
	// says the side is closing, and its close ends the relay.
	Send(data []byte) error
	// NotifyOutput reports false when no more than limit bytes sent are
	// still waiting to go; otherwise it arranges for fn to run once no more
	// than half of limit are, or once the side is closing, and reports
	// true. fn runs on another goroutine, never before NotifyOutput has
	// returned, and once.
	NotifyOutput(limit int64, fn func(error)) bool
	// HoldReadsFor sets or lifts reason's hold on what the side reads; see
	// Connection.HoldReadsFor. A side that has no reasons of its own may
	// treat every reason as one hold, if nothing else holds it.
	HoldReadsFor(reason HoldReason, hold bool)
	// CloseAfterSend closes the side once what was sent to it has gone.
	CloseAfterSend()
	// Close closes the side at once.
	Close() error
}

// RelayEnd names a side of a Relay.
type RelayEnd uint8

const (
	// RelayA is the side the relay was made with, which may begin before
	// the other is there: a client whose upstream is still being dialed.
	RelayA RelayEnd = iota
	// RelayB is the side Attach joins to it.
	RelayB
)

// RelayConfig says how a Relay paces and moves what it carries.
type RelayConfig struct {
	// Watermark is how much may wait to go to one side before the other
	// side's reads are held, until no more than half of it does. Zero is
	// DefaultRelayWatermark. It also bounds what is kept of side A's bytes
	// before B is attached.
	Watermark int64
	// Splice asks each direction to be moved with Connection.SpliceTo, out
	// of user space, once both sides are attached, where both are
	// connections that allow it (TCP or Unix, with nothing layered on them,
	// on Linux). A direction that cannot be spliced, or a side that is no
	// Connection, is relayed the ordinary way. Spliced bytes are counted in
	// Bytes once their splice ends.
	Splice bool
}

// Relay carries what each of two sides reads to the other, from the
// callback that read it, each side paced by the other's backlog: after
// every send that leaves the receiving side with more than the watermark
// still to go, the sending side's reads are held, with HoldRelay, until no
// more than half of it is, as the receiving side's NotifyOutput tells. A
// peer that reads slowly holds the other back through TCP rather than
// through memory here, and one that answers only after its own writes have
// gone through is never waited for, since neither side's own backlog holds
// its reads: NewRelay and Attach turn each side's write backpressure off,
// where it has one (see Connection.SetWriteBackpressure).
//
// Each direction has a flag and a lock of its own, which only a backlog
// past the watermark takes: holding and releasing are ordered by it, so a
// release never undoes a newer hold. Being HoldRelay's, neither touches a
// hold the application set with HoldReads.
//
// Side A may begin before side B is there: its reads are held until Attach
// joins B, and what it had read already is kept, up to the watermark, and
// goes to B first. A side that closes closes the other once what was
// sent to it has gone (Closed).
//
// The sides' handlers call it: Forward from each side's OnData, Closed from
// each side's OnClose. Its methods are safe to call from any goroutine.
type Relay struct {
	a       RelaySide
	limit   int64
	splice  bool
	resumed [2]func(error)
	dirs    [2]relayDir

	// mu orders Attach with what A sends before it and with A's close:
	// early is what A sent before B was there, ends where each piece of it
	// ended, for a datagram connection whose pieces each go as one, and
	// aGone says A closed first.
	mu    sync.Mutex
	early []byte
	ends  []int
	aGone bool
	bDone bool
}

// relayDir is one direction of a Relay: from the side it reads, to the side
// it sends to.
type relayDir struct {
	// to is the side sent to, nil until B is attached for A's direction.
	to atomic.Pointer[relaySide]
	// held says from's reads are held for to's backlog; mu orders setting
	// it, with the hold, against clearing it, with the release.
	// from is the side read, nil until B is attached for B's direction.
	held  atomic.Bool
	mu    sync.Mutex
	from  atomic.Pointer[relaySide]
	bytes atomic.Int64
}

// relaySide is a side as a direction sends to it. conn is the connection
// whose send queue holds what the side is sent, the side itself or an
// HTTP/1.1 tunnel's (RelayQueue), whose backlog is looked at without its
// lock first, so that a send that leaves it short costs no more than two
// loads.
type relaySide struct {
	s    RelaySide
	conn *Connection
}

func newRelaySide(s RelaySide) *relaySide {
	switch v := s.(type) {
	case *Connection:
		return &relaySide{s: s, conn: v}
	case RelayQueue:
		return &relaySide{s: s, conn: v.QueueConnection()}
	}
	return &relaySide{s: s}
}

// RelayQueue is a RelaySide whose sends queue on a connection of its own,
// as an HTTP/1.1 tunnel's do: a relay sending to it looks at that
// connection's backlog without its lock before it calls NotifyOutput.
// QueueConnection reports nil for a side with no such connection, as an
// HTTP/2 or HTTP/3 tunnel, whose connection carries other streams too.
type RelayQueue interface {
	QueueConnection() *Connection
}

// backpressureSetter is a side whose own backlog may pace its reads, which
// a relay turns off.
type backpressureSetter interface{ SetWriteBackpressure(on bool) }

// NewRelay returns a relay whose side A is a, which carries nothing until
// Attach joins side B: a's reads are held from now until then, with
// HoldRelay, and what a has read already, as the round that makes the relay
// may have, is kept for B, up to the watermark. The rest waits in a's
// socket, costing no memory here while B is being dialed. A datagram side
// is not held, as UDP has no flow control to hold it with: its datagrams
// are kept, each as one, up to the watermark, and dropped past it.
func NewRelay(a RelaySide, cfg RelayConfig) *Relay {
	r := &Relay{a: a, limit: cfg.Watermark, splice: cfg.Splice}
	if r.limit <= 0 {
		r.limit = DefaultRelayWatermark
	}
	r.dirs[RelayA].from.Store(newRelaySide(a))
	r.resumed[RelayA] = func(error) { r.dirs[RelayA].release() }
	r.resumed[RelayB] = func(error) { r.dirs[RelayB].release() }
	r.dirs[RelayB].to.Store(newRelaySide(a))
	if s, ok := a.(backpressureSetter); ok {
		s.SetWriteBackpressure(false)
	}
	if !isDatagrams(a) {
		r.dirs[RelayA].held.Store(true)
		a.HoldReadsFor(HoldRelay, true)
	}
	return r
}

// Attach joins b to the relay as side B: what A sent before goes to b first,
// and A's reads, if they were held for it, are let go once b has taken no
// more than the watermark of it. When A has closed already, b still gets
// what A sent and is then closed once that has gone, and Attach reports
// false; after Fail it closes b at once, and reports false too. Attach is
// called once.
func (r *Relay) Attach(b RelaySide) bool {
	if s, ok := b.(backpressureSetter); ok {
		s.SetWriteBackpressure(false)
	}
	to := newRelaySide(b)
	r.dirs[RelayB].from.Store(to)
	r.mu.Lock()
	if r.bDone {
		r.mu.Unlock()
		_ = b.Close()
		return false
	}
	r.bDone = true
	gone := r.aGone
	early, ends := r.early, r.ends
	r.early, r.ends = nil, nil
	if len(early) > 0 {
		if ends != nil {
			start := 0
			for _, end := range ends {
				_ = b.Send(early[start:end])
				start = end
			}
		} else {
			_ = b.Send(early)
		}
		r.dirs[RelayA].bytes.Add(int64(len(early)))
	}
	r.dirs[RelayA].to.Store(to)
	r.mu.Unlock()
	if gone {
		// A's Closed found no B to close: this is its close of B.
		if isDatagrams(b) {
			_ = b.Close()
		} else {
			b.CloseAfterSend()
		}
		return false
	}
	d := &r.dirs[RelayA]
	if d.held.Load() {
		// Held for the early bytes: let go now, unless b has more than the
		// watermark of them, when its drain lets go.
		d.mu.Lock()
		if d.held.Load() && !b.NotifyOutput(r.limit, r.resumed[RelayA]) {
			d.held.Store(false)
			r.a.HoldReadsFor(HoldRelay, false)
		}
		d.mu.Unlock()
	}
	if r.splice {
		r.startSplice()
	}
	return true
}

// Forward sends data, which from read, to the other side, and holds from's
// reads while the other side has more than the watermark still to go. It is
// called from from's OnData; what A sends before B is attached is kept for
// B, and what B sends before Attach has returned goes to A unpaced. A send that fails is dropped: the side it failed on is closing, and its
// Closed ends the other.
func (r *Relay) Forward(from RelayEnd, data []byte) {
	d := &r.dirs[from&1]
	to := d.to.Load()
	if to == nil {
		r.keep(data)
		return
	}
	if to.s.Send(data) != nil {
		return
	}
	d.bytes.Add(int64(len(data)))
	if d.held.Load() {
		return
	}
	if c := to.conn; c != nil && c.backlogWithin(r.limit) {
		return
	}
	d.hold(to.s, r.limit, r.resumed[from&1])
}

// keep keeps what A sent before B was attached, holding A's reads once it
// is the watermark, or sends it on when B was attached meanwhile.
func (r *Relay) keep(data []byte) {
	r.mu.Lock()
	if r.dirs[RelayA].to.Load() != nil {
		r.mu.Unlock()
		r.Forward(RelayA, data)
		return
	}
	if r.aGone || r.bDone {
		// A has ended, its last bytes after its close, or B never comes.
		r.mu.Unlock()
		return
	}
	if isDatagrams(r.a) {
		// Datagrams are never held, as UDP has no flow control to hold them
		// with: those past the watermark are dropped.
		if int64(len(r.early)+len(data)) <= r.limit {
			r.early = append(r.early, data...)
			r.ends = append(r.ends, len(r.early))
		}
		r.mu.Unlock()
		return
	}
	r.early = append(r.early, data...)
	full := int64(len(r.early)) >= r.limit
	r.mu.Unlock()
	if full {
		d := &r.dirs[RelayA]
		d.mu.Lock()
		if !d.held.Load() {
			d.held.Store(true)
			r.a.HoldReadsFor(HoldRelay, true)
		}
		d.mu.Unlock()
	}
}

// hold holds from's reads for to's backlog, unless they are held already or
// to has drained since its backlog was looked at.
func (d *relayDir) hold(to RelaySide, limit int64, resume func(error)) {
	d.mu.Lock()
	// Held under the lock, and the drain's release takes it too: a release
	// that comes before HoldReadsFor below has returned waits for it, and so
	// cannot be undone by it. B, read before Attach has it, is not held.
	from := d.from.Load()
	if from != nil && !d.held.Load() && to.NotifyOutput(limit, resume) {
		d.held.Store(true)
		from.s.HoldReadsFor(HoldRelay, true)
	}
	d.mu.Unlock()
}

// release lets the held side read again, once the other's backlog has
// drained, or it is closing.
func (d *relayDir) release() {
	d.mu.Lock()
	if d.held.Load() {
		d.held.Store(false)
		d.from.Load().s.HoldReadsFor(HoldRelay, false)
	}
	d.mu.Unlock()
}

// Closed is told that from has closed, from its OnClose: the other side is
// closed once what was sent to it has gone, at once for a datagram one. A
// that closes before B is attached leaves that to Attach, which sends B
// what A sent before closing it.
func (r *Relay) Closed(from RelayEnd) {
	var to *relaySide
	if from&1 == RelayA {
		r.mu.Lock()
		r.aGone = true
		// Under the lock, so that an Attach either sees aGone or has stored
		// B for this to close.
		to = r.dirs[RelayA].to.Load()
		r.mu.Unlock()
	} else {
		to = r.dirs[RelayB].to.Load()
	}
	if to == nil {
		return
	}
	if isDatagrams(to.s) {
		_ = to.s.Close()
		return
	}
	to.s.CloseAfterSend()
}

// Fail ends a relay whose side B never came: A is closed once what was sent
// to it has gone. A B attached later is closed.
func (r *Relay) Fail() {
	r.mu.Lock()
	attached := r.bDone
	r.bDone = true
	r.early, r.ends = nil, nil
	r.mu.Unlock()
	if !attached {
		r.a.CloseAfterSend()
	}
}

// Bytes reports how many bytes from has sent through the relay so far:
// what reached the other side's Send, and what A sent before B was attached
// once Attach has sent it on.
func (r *Relay) Bytes(from RelayEnd) int64 { return r.dirs[from&1].bytes.Load() }

// Held reports whether from's reads are held for the other side's backlog.
func (r *Relay) Held(from RelayEnd) bool { return r.dirs[from&1].held.Load() }

// datagramSide is a side that may carry datagrams, each of which a relay
// sends on as one.
type datagramSide interface{ IsUDP() bool }

func isDatagrams(s RelaySide) bool {
	d, ok := s.(datagramSide)
	return ok && d.IsUDP()
}
