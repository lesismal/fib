package sctp

import (
	"testing"
	"time"
)

// TestStrayTimers has T1 and T2 fire in a state that has nothing for them
// to resend: each stops, and the association stays up.
func TestStrayTimers(t *testing.T) {
	l := newLink(t, 1, nil)
	l.connect(false)
	a := l.ends[0]
	a.t1, a.t2 = l.now, l.now
	a.onT1()
	a.onT2()
	if !a.t1.IsZero() || !a.t2.IsZero() || a.State() != StateEstablished {
		t.Fatalf("T1 %v, T2 %v, state %v", a.t1, a.t2, a.State())
	}
	// A message given up twice is given up once.
	m := &outMsg{abandoned: true}
	a.abandon(m)
	// Data on a stream with no channel, and an empty DCEP message, are
	// dropped.
	a.channelMessage(0, &stream{}, PPIDBinary, []byte{1})
	a.handleDCEP(0, &stream{}, nil)
	// Terminating twice closes once.
	closes := 0
	a.cfg.OnClose = func(error) { closes++ }
	a.terminate(nil)
	a.terminate(nil)
	if closes != 1 || a.State() != StateClosed {
		t.Fatalf("%d closes, state %v", closes, a.State())
	}
}

// TestChannelOpenedOnEstablished opens a channel from OnEstablished, before
// the channels made earlier are opened: it is open already, and is left as
// it is.
func TestChannelOpenedOnEstablished(t *testing.T) {
	var e chanEnds
	var during *DataChannel
	var l *testLink
	l = newLink(t, 1, func(i int, c *Config) {
		e.configure(i, c)
		if i == 0 {
			c.OnEstablished = func() {
				ch, err := l.ends[0].OpenChannel(ChannelOptions{Label: "during"})
				if err != nil {
					t.Error(err)
				}
				during = ch
			}
		}
	})
	before, err := l.ends[0].OpenChannel(ChannelOptions{Label: "before"})
	if err != nil {
		t.Fatal(err)
	}
	opens := 0
	before.OnOpen = func() { opens++ }
	l.connect(false)
	l.run(time.Second, func() bool { return len(e.opened[1]) == 2 })
	if during == nil || during.State() != ChannelOpen || before.State() != ChannelOpen || opens != 1 || len(e.opened[1]) != 2 {
		t.Fatalf("during %v, before %v opened %d times, peer opened %d", during, before.State(), opens, len(e.opened[1]))
	}
}
