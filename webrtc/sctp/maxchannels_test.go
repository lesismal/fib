package sctp

import (
	"errors"
	"testing"
	"time"
)

// TestMaxChannels checks Config.MaxChannels: OPENs from the peer past it are
// refused, the peer's channels closing as their streams are reset, and a
// local OpenChannel past it fails with ErrTooManyChannels; once a channel
// closes, there is room for another.
func TestMaxChannels(t *testing.T) {
	var e chanEnds
	l := newLink(t, 1, func(i int, c *Config) {
		e.configure(i, c)
		if i == 1 {
			c.MaxChannels = 2
		}
	})
	l.connect(false)
	a, b := l.ends[0], l.ends[1]
	var mine []*DataChannel
	for range 4 {
		ch, err := a.OpenChannel(ChannelOptions{Label: "x"})
		if err != nil {
			t.Fatal(err)
		}
		e.watch(0, ch)
		mine = append(mine, ch)
	}
	if !l.run(10*time.Second, func() bool { return e.closes[0] == 2 }) {
		t.Fatalf("%d of the refused channels closed, want 2", e.closes[0])
	}
	if n := len(e.opened[1]); n != 2 {
		t.Fatalf("the capped end took %d channels, want 2", n)
	}
	for i, ch := range mine {
		if want := i < 2; (ch.State() == ChannelOpen) != want {
			t.Fatalf("channel %d is %v", i, ch.State())
		}
	}
	if _, err := b.OpenChannel(ChannelOptions{}); !errors.Is(err, ErrTooManyChannels) {
		t.Fatalf("OpenChannel past the cap: %v", err)
	}
	if err := mine[0].Close(); err != nil {
		t.Fatal(err)
	}
	if !l.run(10*time.Second, func() bool { return e.closes[1] == 1 }) {
		t.Fatal("the closed channel did not close at the capped end")
	}
	if _, err := b.OpenChannel(ChannelOptions{}); err != nil {
		t.Fatalf("OpenChannel once a channel closed: %v", err)
	}
}

// TestMaxChannelsRefusesMany checks that refusing more OPENs than one
// packet can name resets in requests that each fit the MTU, and that every
// refused channel closes.
func TestMaxChannelsRefusesMany(t *testing.T) {
	var e chanEnds
	l := newLink(t, 1, func(i int, c *Config) {
		e.configure(i, c)
		c.MaxChannels = 1
		if i == 0 {
			c.MaxChannels = -1
		}
	})
	big := 0
	l.drop = func(_ int, p []byte) bool {
		if len(p) > DefaultMTU {
			big++
		}
		return false
	}
	l.connect(false)
	const n = 1500
	for range n {
		ch, err := l.ends[0].OpenChannel(ChannelOptions{})
		if err != nil {
			t.Fatal(err)
		}
		e.watch(0, ch)
	}
	if !l.run(time.Minute, func() bool { return e.closes[0] == n-1 }) {
		t.Fatalf("%d of %d refused channels closed", e.closes[0], n-1)
	}
	if big > 0 {
		t.Fatalf("%d packets past the MTU", big)
	}
}
