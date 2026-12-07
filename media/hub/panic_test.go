package hub

import (
	"errors"
	"testing"
	"time"

	"github.com/lesismal/fib/media/av"
)

// TestSinkPanic checks that a sink that panics under the stream's mutex
// is ended with ErrSinkPanicked while the stream, its mutex and its other
// subscribers go on.
func TestSinkPanic(t *testing.T) {
	h := New(Config{})
	pub, err := h.Publish("s", avTracks, PublishInfo{})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	bad, good := &recorder{}, &recorder{}
	bad.onPkt = func(*av.Packet) { panic("boom") }
	if _, err := h.Subscribe("s", bad, SubscribeOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Subscribe("s", good, SubscribeOptions{}); err != nil {
		t.Fatal(err)
	}
	// Each write must return: a mutex left held would hang the second.
	done := make(chan struct{})
	go func() {
		defer close(done)
		pub.WritePacket(apkt(0))
		pub.WritePacket(apkt(20))
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("WritePacket hung after a sink panicked")
	}
	_, dts, closed := bad.state()
	if len(dts) != 1 || len(closed) != 1 || !errors.Is(closed[0], ErrSinkPanicked) {
		t.Fatalf("panicking sink: %v %v", dts, closed)
	}
	if _, dts, closed := good.state(); len(dts) != 2 || len(closed) != 0 {
		t.Fatalf("other sink: %v %v", dts, closed)
	}
	if info, _ := h.Stream("s"); info.Subscribers != 1 {
		t.Fatalf("%d subscribers", info.Subscribers)
	}
	// A sink panicking in OnTracks while subscribing, and in OnClose.
	bad2 := &panicClose{}
	bad2.onTrack = func() { panic("tracks") }
	if _, err := h.Subscribe("s", bad2, SubscribeOptions{}); err != nil {
		t.Fatal(err)
	}
	if info, _ := h.Stream("s"); info.Subscribers != 1 {
		t.Fatalf("%d subscribers after a panic in Subscribe", info.Subscribers)
	}
}

// panicClose is a recorder whose OnClose panics too.
type panicClose struct{ recorder }

func (p *panicClose) OnClose(error) { panic("close") }
