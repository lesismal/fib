package core

import (
	"slices"
	"sync"
	"testing"
)

// relayStubSide is a RelaySide that records what is done to it. backlog
// says NotifyOutput finds more than the limit waiting.
type relayStubSide struct {
	mu        sync.Mutex
	sent      []string
	backlog   bool
	holds     []bool
	closed    bool
	afterSend bool
}

func (s *relayStubSide) Send(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, string(data))
	return nil
}

func (s *relayStubSide) NotifyOutput(int64, func(error)) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backlog
}

func (s *relayStubSide) HoldReadsFor(_ HoldReason, hold bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.holds = append(s.holds, hold)
}

func (s *relayStubSide) CloseAfterSend() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.afterSend = true
}

func (s *relayStubSide) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *relayStubSide) state() (sent []string, holds []bool, closed, afterSend bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent), slices.Clone(s.holds), s.closed, s.afterSend
}

// relayStubDatagrams is a relayStubSide that carries datagrams.
type relayStubDatagrams struct{ relayStubSide }

func (*relayStubDatagrams) IsUDP() bool { return true }

// relayStubQueue is a relayStubSide that is a RelayQueue with no connection
// of its own.
type relayStubQueue struct{ relayStubSide }

func (*relayStubQueue) QueueConnection() *Connection { return nil }

// A side that is a RelayQueue is sent to through its queue's connection, and
// one that is neither that nor a Connection through itself.
func TestRelaySideKinds(t *testing.T) {
	q := &relayStubQueue{}
	if s := newRelaySide(q); s.s != q || s.conn != nil {
		t.Fatalf("a RelayQueue side: %+v", s)
	}
	p := &relayStubSide{}
	if s := newRelaySide(p); s.s != p || s.conn != nil {
		t.Fatalf("a plain side: %+v", s)
	}
}

// A B attached after Fail is closed at once.
func TestRelayAttachAfterFail(t *testing.T) {
	a, b := &relayStubSide{}, &relayStubSide{}
	r := NewRelay(a, RelayConfig{})
	r.Fail()
	if r.Attach(b) {
		t.Fatal("Attach after Fail reported true")
	}
	if _, _, closed, _ := b.state(); !closed {
		t.Fatal("a B attached after Fail was not closed")
	}
	if _, _, _, afterSend := a.state(); !afterSend {
		t.Fatal("Fail did not close A after its sends")
	}
}

// Datagrams A sends before B is there are kept each as one, up to the
// watermark, and those past it dropped; B gets them one at a time. A
// datagram side's close closes the other at once.
func TestRelayKeepsDatagramsForB(t *testing.T) {
	a := &relayStubDatagrams{}
	b := &relayStubDatagrams{}
	r := NewRelay(a, RelayConfig{Watermark: 8})
	if _, holds, _, _ := a.state(); len(holds) != 0 {
		t.Fatalf("a datagram side was held: %v", holds)
	}
	r.Forward(RelayA, []byte("abc"))
	r.Forward(RelayA, []byte("defg"))
	r.Forward(RelayA, []byte("toolong")) // past the watermark: dropped
	if !r.Attach(b) {
		t.Fatal("Attach reported false")
	}
	if sent, _, _, _ := b.state(); !slices.Equal(sent, []string{"abc", "defg"}) {
		t.Fatalf("B got %q, want the two datagrams that fit", sent)
	}
	if got := r.Bytes(RelayA); got != 7 {
		t.Fatalf("Bytes(A) %d, want 7", got)
	}
	r.Closed(RelayA)
	if _, _, closed, _ := b.state(); !closed {
		t.Fatal("A's close did not close datagram side B")
	}
}

// A datagram side A that closes before B is attached has Attach close B at
// once, after what A sent before.
func TestRelayDatagramAGoneBeforeAttach(t *testing.T) {
	a := &relayStubDatagrams{}
	b := &relayStubDatagrams{}
	r := NewRelay(a, RelayConfig{})
	r.Forward(RelayA, []byte("last"))
	r.Closed(RelayA)
	// What A sends after its close is not kept.
	r.Forward(RelayA, []byte("after"))
	if r.Attach(b) {
		t.Fatal("Attach after A closed reported true")
	}
	sent, _, closed, _ := b.state()
	if !slices.Equal(sent, []string{"last"}) || !closed {
		t.Fatalf("B got %q, closed %v; want A's datagram and a close", sent, closed)
	}
}

// A stream A's bytes kept for B hold its reads once they reach the
// watermark, and bytes kept once B is there go straight to it. With B's
// backlog past the watermark, A stays held, and what it forwards meanwhile
// still goes to B.
func TestRelayKeepHoldsAtTheWatermark(t *testing.T) {
	a := &relayStubSide{}
	b := &relayStubSide{backlog: true}
	r := NewRelay(a, RelayConfig{Watermark: 4, Splice: true})
	// As if B's drain had let A go before B came.
	r.dirs[RelayA].release()
	if r.Held(RelayA) {
		t.Fatal("A still held after its release")
	}
	r.Forward(RelayA, []byte("12345"))
	if !r.Held(RelayA) {
		t.Fatal("A not held with the watermark kept for B")
	}
	if !r.Attach(b) {
		t.Fatal("Attach reported false")
	}
	if !r.Held(RelayA) {
		t.Fatal("A let go with B's backlog past the watermark")
	}
	r.Forward(RelayA, []byte("6"))
	// A keep that finds B attached meanwhile sends straight on.
	r.keep([]byte("7"))
	if sent, _, _, _ := b.state(); !slices.Equal(sent, []string{"12345", "6", "7"}) {
		t.Fatalf("B got %q", sent)
	}
	if _, holds, _, _ := a.state(); !slices.Equal(holds, []bool{true, false, true}) {
		t.Fatalf("A's holds %v, want held, let go, held", holds)
	}
	if got := r.Bytes(RelayA); got != 7 {
		t.Fatalf("Bytes(A) %d, want 7", got)
	}
}
