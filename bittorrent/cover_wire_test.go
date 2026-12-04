package bittorrent

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/peer"
)

// wireTimeout bounds each wait of a rawPeer.
const wireTimeout = 10 * time.Second

// rawPeer is a peer speaking the wire protocol by hand, in plaintext, to
// drive a client through what a well-behaved client would not send.
type rawPeer struct {
	t    *testing.T
	conn net.Conn
	id   [20]byte
	hs   peer.Handshake // the client's
	msgs chan *peer.Message
}

type rawOpt func(*peer.Handshake)

func noFast(h *peer.Handshake)     { h.Reserved.SetFast(false) }
func noExtended(h *peer.Handshake) { h.Reserved.SetExtended(false) }

// dialRaw connects to c and handshakes for info hash ih.
func dialRaw(t *testing.T, c *Client, ih [20]byte, opts ...rawOpt) *rawPeer {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addrOf(c), wireTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	h := peer.Handshake{InfoHash: ih, PeerID: peer.NewPeerID("-TT0001-")}
	h.Reserved.SetExtended(true)
	h.Reserved.SetFast(true)
	for _, o := range opts {
		o(&h)
	}
	conn.SetDeadline(time.Now().Add(wireTimeout))
	if _, err := conn.Write(peer.AppendHandshake(nil, &h)); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, peer.HandshakeLen)
	if _, err := io.ReadFull(conn, b); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	conn.SetDeadline(time.Time{})
	r := &rawPeer{t: t, conn: conn, id: h.PeerID, msgs: make(chan *peer.Message, 1024)}
	if r.hs, err = peer.ParseHandshake(b); err != nil {
		t.Fatal(err)
	}
	go r.readLoop()
	return r
}

// dialRefused connects to c as dialRaw does, for a connection c refuses: it
// may answer the handshake first or close at once, and only the end of the
// connection, within wireTimeout, is waited for.
func dialRefused(t *testing.T, c *Client, ih [20]byte, opts ...rawOpt) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addrOf(c), wireTimeout)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	h := peer.Handshake{InfoHash: ih, PeerID: peer.NewPeerID("-TT0001-")}
	h.Reserved.SetExtended(true)
	h.Reserved.SetFast(true)
	for _, o := range opts {
		o(&h)
	}
	conn.SetDeadline(time.Now().Add(wireTimeout))
	// A write to a connection already closed fails, which is a refusal too.
	_, _ = conn.Write(peer.AppendHandshake(nil, &h))
	buf := make([]byte, 4096)
	for {
		if _, err := conn.Read(buf); err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				t.Fatal("connection not closed")
			}
			return
		}
	}
}

func (r *rawPeer) readLoop() {
	defer close(r.msgs)
	var p peer.Parser
	buf := make([]byte, 64<<10)
	for {
		r.conn.SetReadDeadline(time.Now().Add(2 * wireTimeout))
		n, err := r.conn.Read(buf)
		if n > 0 {
			ferr := p.Feed(buf[:n], func(m *peer.Message) error {
				cp := *m
				cp.Data = append([]byte(nil), m.Data...)
				select {
				case r.msgs <- &cp:
				default: // nobody reads: drop
				}
				return nil
			})
			if ferr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (r *rawPeer) send(ms ...*peer.Message) {
	r.t.Helper()
	var b []byte
	for _, m := range ms {
		b = peer.AppendMessage(b, m)
	}
	r.conn.SetWriteDeadline(time.Now().Add(wireTimeout))
	if _, err := r.conn.Write(b); err != nil {
		r.t.Fatalf("send: %v", err)
	}
}

// sendExt sends an extension message of id (0 is the handshake).
func (r *rawPeer) sendExt(id uint8, payload []byte) {
	r.t.Helper()
	r.send(&peer.Message{Type: peer.MsgExtended, ExtendedID: id, Data: payload})
}

func (r *rawPeer) sendExtHandshake(h *peer.ExtendedHandshake) {
	r.t.Helper()
	b, err := h.Marshal()
	if err != nil {
		r.t.Fatal(err)
	}
	r.sendExt(0, b)
}

// expect waits for a message match accepts, failing the test after
// wireTimeout or when the connection closes first.
func (r *rawPeer) expect(what string, match func(*peer.Message) bool) *peer.Message {
	r.t.Helper()
	deadline := time.After(wireTimeout)
	for {
		select {
		case m, ok := <-r.msgs:
			if !ok {
				r.t.Fatalf("closed waiting for %s", what)
			}
			if match(m) {
				return m
			}
		case <-deadline:
			r.t.Fatalf("no %s", what)
		}
	}
}

func isType(typ peer.MessageType) func(*peer.Message) bool {
	return func(m *peer.Message) bool { return !m.Keepalive && m.Type == typ }
}

// waitClosed waits for the client to close the connection.
func (r *rawPeer) waitClosed() {
	r.t.Helper()
	deadline := time.After(wireTimeout)
	for {
		select {
		case _, ok := <-r.msgs:
			if !ok {
				return
			}
		case <-deadline:
			r.t.Fatal("connection not closed")
		}
	}
}

// peerOf waits for the client's side of r's connection in tor.
func peerOf(t *testing.T, tor *Torrent, r *rawPeer) *peerConn {
	t.Helper()
	var pc *peerConn
	waitFor(t, "peer connection", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		for _, p := range tor.peers {
			if p.c.PeerID() == r.id {
				pc = p
				return true
			}
		}
		return false
	})
	return pc
}

// locked runs fn under tor.mu.
func locked(tor *Torrent, fn func()) {
	tor.mu.Lock()
	defer tor.mu.Unlock()
	fn()
}
