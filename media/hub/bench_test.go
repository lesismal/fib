package hub

import (
	"fmt"
	"testing"

	"github.com/lesismal/fib/media/av"
)

// countSink is a Sink that counts what it hears. A subscriber's own work is
// its sink's, so counting keeps the benchmark's numbers the hub's.
type countSink struct{ pkts int }

func (s *countSink) OnTracks([]*av.Track) {}
func (s *countSink) OnPacket(*av.Packet)  { s.pkts++ }
func (s *countSink) OnClose(error)        {}

// BenchmarkFanOut measures what a published packet costs the hub per
// subscriber: the stream's lock, the GOP cache's bookkeeping and one OnPacket
// per subscriber, from one to a thousand of them.
func BenchmarkFanOut(b *testing.B) {
	for _, n := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("subs=%d", n), func(b *testing.B) {
			h := New(Config{})
			p, err := h.Publish("live/a", avTracks, PublishInfo{})
			if err != nil {
				b.Fatal(err)
			}
			subs := make([]*Subscription, n)
			for i := range subs {
				subs[i], err = h.Subscribe("live/a", &countSink{}, SubscribeOptions{NoGOPCache: true})
				if err != nil {
					b.Fatal(err)
				}
			}
			defer func() {
				for _, s := range subs {
					s.Close()
				}
			}()
			p.WritePacket(vpkt(0, true))
			pkt := vpkt(1, false)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				pkt.DTS, pkt.PTS = ms(i), ms(i)
				p.WritePacket(pkt)
			}
		})
	}
}
