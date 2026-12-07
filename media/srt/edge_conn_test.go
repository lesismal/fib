package srt

import (
	"math"
	"net/netip"
	"testing"
	"time"
)

// TestKEKCacheBound: a deriver whose cache is full starts it again.
func TestKEKCacheBound(t *testing.T) {
	d := newKEKDeriver(0)
	for i := range kekCacheSize {
		d.cache[kekKey{passphrase: "x", salt: [8]byte{byte(i), byte(i >> 8)}, keyLen: 16}] = nil
	}
	km, err := newKeyMaterial(newRand(5), 16)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.kek(km, "0123456789abc", netip.Addr{}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if len(d.cache) != 1 {
		t.Fatalf("%d cached", len(d.cache))
	}
	// A KEK PBKDF2 refuses, of a key length of zero, fails the derivation
	// and the KM message.
	bad := &keyMaterial{}
	if _, err := d.kek(bad, "0123456789abc", netip.Addr{}, time.Now()); err == nil {
		t.Fatal("a KEK of no length derived")
	}
	if _, err := bad.marshal("0123456789abc"); err == nil {
		t.Fatal("a KM of no key length made")
	}
}

// TestKMRefreshKeepsKeys: a refresh under the same salt that carries one
// key keeps the other.
func TestKMRefreshKeepsKeys(t *testing.T) {
	pass := "0123456789abc"
	s := newSim(t, Config{Passphrase: pass}, Config{Passphrase: pass})
	s.connect()
	l := s.server.conn
	// The odd key alone: the even one stays.
	km := *s.caller.conn.km
	km.odd, km.even = make([]byte, km.keyLen), nil
	km.odd[0] = 7
	msg, err := km.marshal(pass)
	if err != nil {
		t.Fatal(err)
	}
	l.handleKMRefresh(msg, s.now)
	if l.crypt.even == nil || l.crypt.odd == nil {
		t.Fatal("a key lost")
	}
	// The even key alone: the odd one stays.
	km = *s.caller.conn.km
	km.odd = nil
	msg, _ = km.marshal(pass)
	l.handleKMRefresh(msg, s.now)
	if l.crypt.even == nil || l.crypt.odd == nil {
		t.Fatal("a key lost")
	}
}

// TestListenerOddKey: a caller whose keying material has the odd key alone
// sends with it.
func TestListenerOddKey(t *testing.T) {
	pass := "0123456789abc"
	s := newSim(t, Config{Passphrase: pass}, Config{Passphrase: pass})
	c := s.caller.conn
	km := *c.km
	km.odd, km.even = km.even, nil
	var err error
	if c.kmMsg, err = km.marshal(pass); err != nil {
		t.Fatal(err)
	}
	if c.crypt, err = newCryptor(&km); err != nil {
		t.Fatal(err)
	}
	c.km, c.kk = &km, kkOdd
	s.connect()
	if s.server.conn.kk != kkOdd {
		t.Fatalf("key %d", s.server.conn.kk)
	}
	_ = c.Write(payload(1, 300), s.now)
	s.run(time.Second)
	checkData(t, s.server.data, 1, 2, nil)
}

// TestCloseWhileDelivering: a receiver closed by the data it delivers stops
// there.
func TestCloseWhileDelivering(t *testing.T) {
	s := newSim(t, Config{}, Config{})
	s.connect()
	r := s.server.conn
	r.cfg.OnData = func([]byte) { r.Close(s.now) }
	for i := range 3 {
		_ = s.caller.conn.Write(payload(i, 100), s.now)
	}
	s.run(time.Second)
	if r.State() != StateClosed {
		t.Fatal("not closed")
	}
}

// TestSenderReceiverInternals drives the bookkeeping of a connected pair
// through cases the protocol does not reach on its own.
func TestSenderReceiverInternals(t *testing.T) {
	s := newSim(t, Config{}, Config{})
	s.connect()
	c, r := s.caller.conn, s.server.conn

	// A retransmission of what is no longer in the send buffer.
	retrans := c.stats.PacketsRetrans
	c.rexmit = []uint32{seqAdd(c.sndBase, -1)}
	c.trySend(s.now)
	if len(c.rexmit) != 0 || c.stats.PacketsRetrans != retrans {
		t.Fatal("stale retransmission sent")
	}

	// The ACK number wraps past zero.
	c.ackNo = math.MaxUint32
	c.sendACK(s.now)
	if c.ackNo != 1 {
		t.Fatalf("ack number %d", c.ackNo)
	}

	// A drop request that misses one loss range keeps it.
	base := r.rcvBase
	r.loss = []lossEntry{
		{lossRange: lossRange{seqAdd(base, 1), seqAdd(base, 2)}},
		{lossRange: lossRange{seqAdd(base, 5), seqAdd(base, 6)}},
	}
	r.rcvMax = seqAdd(base, 10)
	r.handleDropReq(seqAdd(base, 5), seqAdd(base, 6))
	if len(r.loss) != 1 || r.loss[0].from != seqAdd(base, 1) {
		t.Fatalf("loss %+v", r.loss)
	}

	// A count of packets none of the slots hold delivers nothing.
	r.rcvCount = 1
	r.deliverAll()
	if r.rcvBase != base {
		t.Fatal("moved on without a packet")
	}
	r.rcvCount, r.loss, r.rcvMax = 0, nil, base

	// Moving past the highest sequence number received moves it along.
	r.advance(1)
	if r.rcvMax != r.rcvBase || r.rcvBase != seqAdd(base, 1) {
		t.Fatalf("max %d base %d", r.rcvMax, r.rcvBase)
	}
}
