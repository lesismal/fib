package hub

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestClosedSubscriptionsSkipped(t *testing.T) {
	// A subscription closed by another sink's callback, while the
	// stream's mutex is held, hears no tracks: not when a reserved
	// publisher goes live, nor at a later SetTracks.
	h := New(Config{})
	defer h.Close()
	p, err := h.Reserve("g", PublishInfo{})
	if err != nil {
		t.Fatal(err)
	}
	var victim atomic.Pointer[Subscription]
	closer := &recorder{onTrack: func() {
		if s := victim.Load(); s != nil {
			s.Close()
		}
	}}
	if _, err := h.Subscribe("g", closer, SubscribeOptions{Wait: time.Minute}); err != nil {
		t.Fatal(err)
	}
	first := &recorder{}
	sub, err := h.Subscribe("g", first, SubscribeOptions{Wait: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	victim.Store(sub)
	p.SetTracks(avTracks)
	if n, _, _ := first.state(); n != 0 {
		t.Fatal("closed subscription went live")
	}
	second := &recorder{}
	if sub, err = h.Subscribe("g", second, SubscribeOptions{}); err != nil {
		t.Fatal(err)
	}
	if n, _, _ := second.state(); n != 1 {
		t.Fatal(n)
	}
	victim.Store(sub)
	p.SetTracks(audioOnly)
	if n, _, _ := second.state(); n != 1 {
		t.Fatal("closed subscription heard new tracks")
	}
	p.Close()
}

func TestReapSweeps(t *testing.T) {
	// A reap that runs once the hub's mutex is free unlinks what closed
	// meanwhile, and removes the stream.
	h := New(Config{})
	p, _ := h.Publish("r", avTracks, PublishInfo{})
	st := p.st
	h.mu.Lock()
	p.Close()
	st.mu.Lock()
	gone := &Subscription{st: st, sink: &recorder{}}
	gone.closed.Store(true)
	st.subs = append(st.subs, gone)
	st.sweep.Store(true)
	st.mu.Unlock()
	h.mu.Unlock()
	// Wait on the stream's own mutex: Streams would sweep it first.
	waitFor(t, func() bool {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.removed
	})
	st.mu.Lock()
	n := len(st.subs)
	st.mu.Unlock()
	if n != 0 || len(h.Streams()) != 0 {
		t.Fatal(n, h.Streams())
	}
}
