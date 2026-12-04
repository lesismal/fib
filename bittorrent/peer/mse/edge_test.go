package mse

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

var errRand = errors.New("rand failed")

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errRand }

type zeroReader struct{}

func (zeroReader) Read(b []byte) (int, error) {
	clear(b)
	return len(b), nil
}

// zeroPadRand draws a random private key, then zeros: every padding is
// empty, so that the handshake's messages are laid out at known offsets.
func zeroPadRand() io.Reader {
	k := randKey()
	return io.MultiReader(bytes.NewReader(k[:]), zeroReader{})
}

// randThenFail gives a private key's worth of random bytes, then extra,
// then fails.
func randThenFail(extra ...byte) io.Reader {
	k := randKey()
	return io.MultiReader(bytes.NewReader(k[:]), bytes.NewReader(extra), errReader{})
}

func TestKeyFunc(t *testing.T) {
	skey := randKey()
	req2 := Req2(skey)
	keys := KeyFunc(func(r [20]byte) ([20]byte, bool) { return skey, r == req2 })
	_, rb, err := run(t, NewInitiator(skey, Both, nil), NewReceiver(keys, Prefer), 64, 3)
	if err != nil || rb.SKey != skey {
		t.Fatalf("KeyFunc: %v", err)
	}
}

func TestInitiatorMisuse(t *testing.T) {
	a := NewInitiator(randKey(), Both, nil)
	if _, _, err := a.Feed(nil); err == nil {
		t.Fatal("Feed before Start")
	}
	if _, err := a.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Start(); err == nil {
		t.Fatal("Start twice")
	}
	if _, err := NewInitiator(randKey(), 0, nil).Start(); !errors.Is(err, ErrNoMethod) {
		t.Fatalf("no method: %v", err)
	}
	if _, err := NewInitiator(randKey(), Both, make([]byte, 70000)).Start(); err == nil {
		t.Fatal("long initial payload")
	}
	for _, rnd := range []io.Reader{errReader{}, randThenFail(), randThenFail(0, 5)} {
		a := NewInitiator(randKey(), Both, nil)
		a.rnd = rnd
		if _, err := a.Start(); !errors.Is(err, errRand) {
			t.Fatalf("rand failure: %v", err)
		}
	}

	// Yb then more than the padding allows without the VC.
	a = NewInitiator(randKey(), Both, nil)
	if _, err := a.Start(); err != nil {
		t.Fatal(err)
	}
	in := make([]byte, KeySize+MaxPad+20)
	in[KeySize-1] = 2
	if _, _, err := a.Feed(in); !errors.Is(err, ErrNoSync) {
		t.Fatalf("no VC: %v", err)
	}
	if _, _, err := a.Feed(nil); err == nil {
		t.Fatal("Feed after failure")
	}

	// The step of a finished handshake does nothing.
	if out, err := (&Initiator{state: iDone}).step(); out != nil || err != nil {
		t.Fatal("step when done")
	}
	if out, err := (&Receiver{state: rDone}).step(); out != nil || err != nil {
		t.Fatal("step when done")
	}
}

// receiverAnswer runs a handshake up to the receiver's last message, every
// padding empty, and returns the initiator waiting for it and the message.
func receiverAnswer(t *testing.T) (*Initiator, []byte) {
	t.Helper()
	skey := randKey()
	var keys KeyTable
	keys.Add(skey)
	a := NewInitiator(skey, Both, nil)
	a.rnd = zeroPadRand()
	b := NewReceiver(&keys, Allow)
	b.rnd = zeroPadRand()
	out, err := a.Start()
	if err != nil {
		t.Fatal(err)
	}
	yb, _, err := b.Feed(out)
	if err != nil || len(yb) != KeySize {
		t.Fatalf("yb %d: %v", len(yb), err)
	}
	msg3, _, err := a.Feed(yb)
	if err != nil {
		t.Fatal(err)
	}
	last, done, err := b.Feed(msg3)
	if err != nil || !done || len(last) != 14 {
		t.Fatalf("last %d done %v: %v", len(last), done, err)
	}
	if _, done, err := b.Feed(nil); !done || err == nil {
		t.Fatal("Feed after done")
	}
	return a, last
}

func TestInitiatorRefusesAnswer(t *testing.T) {
	// The receiver selected plaintext; turn it into a method not provided.
	a, last := receiverAnswer(t)
	last[11] ^= byte(Plaintext) ^ 0x04
	if _, _, err := a.Feed(last); !errors.Is(err, ErrNoMethod) {
		t.Fatalf("select: %v", err)
	}
	a, last = receiverAnswer(t)
	last[12] ^= 0xff
	if _, _, err := a.Feed(last); !errors.Is(err, ErrPadding) {
		t.Fatalf("padding: %v", err)
	}
	a, last = receiverAnswer(t)
	if _, done, err := a.Feed(append(last, 'x')); !done || err != nil {
		t.Fatalf("untouched: done %v: %v", done, err)
	}
	if r := a.Result(); string(r.Rest) != "x" {
		t.Fatalf("rest %q", r.Rest)
	}
	if _, done, err := a.Feed(nil); !done || err == nil {
		t.Fatal("Feed after done")
	}
}

// initiatorThird runs a handshake up to the initiator's third message,
// every padding empty, and returns the receiver waiting for it and the
// message: req1, req2^req3, then VC, crypto_provide, len(PadC) and len(IA)
// encrypted, at 40, 48, 52 and 54.
func initiatorThird(t *testing.T, brnd io.Reader) (*Receiver, []byte) {
	t.Helper()
	skey := randKey()
	var keys KeyTable
	keys.Add(skey)
	a := NewInitiator(skey, Both, nil)
	a.rnd = zeroPadRand()
	b := NewReceiver(&keys, Allow)
	b.rnd = brnd
	out, err := a.Start()
	if err != nil {
		t.Fatal(err)
	}
	yb, _, err := b.Feed(out)
	if err != nil {
		t.Fatal(err)
	}
	msg3, _, err := a.Feed(yb)
	if err != nil || len(msg3) != 56 {
		t.Fatalf("msg3 %d: %v", len(msg3), err)
	}
	return b, msg3
}

func TestReceiverRefusesThird(t *testing.T) {
	b, msg3 := initiatorThird(t, zeroPadRand())
	msg3[40] ^= 1
	if _, _, err := b.Feed(msg3); !errors.Is(err, ErrBadVC) {
		t.Fatalf("VC: %v", err)
	}
	if _, _, err := b.Feed(nil); err == nil {
		t.Fatal("Feed after failure")
	}

	b, msg3 = initiatorThird(t, zeroPadRand())
	msg3[52] ^= 0xff
	if _, _, err := b.Feed(msg3); !errors.Is(err, ErrPadding) {
		t.Fatalf("padding: %v", err)
	}

	// A PadC of 5 bytes, not all there yet.
	b, msg3 = initiatorThird(t, zeroPadRand())
	msg3[53] ^= 5
	if _, done, err := b.Feed(msg3[:55]); done || err != nil {
		t.Fatalf("partial PadC: done %v: %v", done, err)
	}

	// What follows the third message in the same read is the payload.
	b, msg3 = initiatorThird(t, zeroPadRand())
	if _, done, err := b.Feed(append(msg3, "extra"...)); !done || err != nil {
		t.Fatalf("done %v: %v", done, err)
	}
	if r := b.Result(); string(r.Rest) != "extra" || r.Method != Plaintext {
		t.Fatalf("result %+v", r)
	}

	// PadD cannot be drawn.
	b, msg3 = initiatorThird(t, randThenFail(0, 0))
	if _, _, err := b.Feed(msg3); !errors.Is(err, errRand) {
		t.Fatalf("PadD: %v", err)
	}
}

func TestReceiverRandFailure(t *testing.T) {
	ya, err := NewInitiator(randKey(), Both, nil).Start()
	if err != nil {
		t.Fatal(err)
	}
	for _, rnd := range []io.Reader{errReader{}, randThenFail()} {
		b := NewReceiver(new(KeyTable), Allow)
		b.rnd = rnd
		if _, _, err := b.Feed(ya); !errors.Is(err, errRand) {
			t.Fatalf("rand failure: %v", err)
		}
	}
	// A public key out of range.
	b := NewReceiver(new(KeyTable), Allow)
	if _, _, err := b.Feed(make([]byte, KeySize)); !errors.Is(err, ErrBadKey) {
		t.Fatalf("Y=0: %v", err)
	}
}

func TestNetConnFailures(t *testing.T) {
	const timeout = 5 * time.Second

	if _, err := Client(nil, randKey(), 0, nil, timeout); !errors.Is(err, ErrNoMethod) {
		t.Fatalf("no method: %v", err)
	}

	// The first write fails.
	c1, c2 := net.Pipe()
	_ = c2.Close()
	if _, err := Client(c1, randKey(), Both, nil, timeout); err == nil {
		t.Fatal("write to a closed pipe")
	}
	_ = c1.Close()

	// The peer hangs up before a byte.
	c1, c2 = net.Pipe()
	_ = c2.Close()
	if _, err := Server(c1, new(KeyTable), Allow, timeout); err == nil {
		t.Fatal("read from a closed pipe")
	}
	_ = c1.Close()

	// The peer sends what is not a handshake.
	c1, c2 = net.Pipe()
	go func() {
		_ = c2.SetWriteDeadline(time.Now().Add(timeout))
		_, _ = c2.Write(make([]byte, KeySize))
	}()
	if _, err := Server(c1, new(KeyTable), Allow, timeout); !errors.Is(err, ErrBadKey) {
		t.Fatalf("bad key: %v", err)
	}
	_ = c1.Close()
	_ = c2.Close()

	// The peer sends Ya and leaves before Yb can go.
	c1, c2 = net.Pipe()
	go func() {
		ya, _ := NewInitiator(randKey(), Both, nil).Start()
		_ = c2.SetWriteDeadline(time.Now().Add(timeout))
		_, _ = c2.Write(ya)
		_ = c2.Close()
	}()
	if _, err := Server(c1, new(KeyTable), Allow, timeout); err == nil {
		t.Fatal("write of Yb to a closed pipe")
	}
	_ = c1.Close()
}
