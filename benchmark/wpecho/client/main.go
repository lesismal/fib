// Command client drives an echo server: conns connections, each with depth
// messages of size bytes in flight, for a duration, and reports echoes a
// second and latency percentiles.
package main

import (
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9100", "server address")
	conns := flag.Int("c", 1000, "connections")
	depth := flag.Int("d", 1, "messages in flight per connection")
	size := flag.Int("s", 64, "message size")
	dur := flag.Duration("t", 20*time.Second, "measured duration")
	warm := flag.Duration("w", 3*time.Second, "warm-up")
	flag.Parse()

	var counting atomic.Bool
	var total atomic.Int64
	var stop atomic.Bool
	var wg sync.WaitGroup
	var mu sync.Mutex
	var lats []time.Duration
	var dialErr atomic.Int64
	for i := 0; i < *conns; i++ {
		c, err := net.Dial("tcp", *addr)
		if err != nil {
			dialErr.Add(1)
			continue
		}
		wg.Add(1)
		go func(c net.Conn, i int) {
			defer wg.Done()
			defer c.Close()
			out := make([]byte, *size**depth)
			in := make([]byte, *size**depth)
			var local []time.Duration
			var n int64
			for !stop.Load() {
				start := time.Now()
				if _, err := c.Write(out); err != nil {
					return
				}
				if _, err := io.ReadFull(c, in); err != nil {
					return
				}
				if counting.Load() {
					n += int64(*depth)
					if n%int64(16**depth) == 0 {
						local = append(local, time.Since(start))
					}
				}
			}
			total.Add(n)
			mu.Lock()
			lats = append(lats, local...)
			mu.Unlock()
		}(c, i)
	}
	time.Sleep(*warm)
	counting.Store(true)
	t0 := time.Now()
	time.Sleep(*dur)
	counting.Store(false)
	el := time.Since(t0)
	stop.Store(true)
	wg.Wait()
	sort.Slice(lats, func(a, b int) bool { return lats[a] < lats[b] })
	p := func(q float64) time.Duration {
		if len(lats) == 0 {
			return 0
		}
		return lats[int(q*float64(len(lats)-1))]
	}
	fmt.Printf("rate=%.0f p50_us=%d p99_us=%d p999_us=%d dial_err=%d\n",
		float64(total.Load())/el.Seconds(), p(0.5).Microseconds(), p(0.99).Microseconds(), p(0.999).Microseconds(), dialErr.Load())
	if dialErr.Load() > 0 {
		os.Exit(1)
	}
}
