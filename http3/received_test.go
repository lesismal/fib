package http3

import (
	stdhttp "net/http"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// receivedSlack bounds how far ahead of a later clock read a recorded time may
// be. A run of QUIC's calls whose clock reading is no later than the previous
// run's on its connection is kept a nanosecond on, so that separate runs do
// not share a time; on a clock read a tick at a time, as Windows' is, that can
// put a recorded time a few nanoseconds after a clock read taken later in the
// same tick. A microsecond is a thousand such runs, more than these tests
// make, and far below the seconds-scale errors they look for.
const receivedSlack = time.Microsecond

// TestServerConnNowMovesOn checks that a run of QUIC's calls whose clock
// reading is not later than the previous run's gets a time a nanosecond on, so
// that requests whose heads were read in separate runs do not share a
// Received where the clock is read a tick at a time, as Windows' is.
func TestServerConnNowMovesOn(t *testing.T) {
	var sc serverConn
	// A previous run whose reading the clock has not got past yet, as a run
	// in the same clock tick gives.
	prev := time.Now().Add(time.Hour)
	sc.lastCall = prev
	first := sc.now()
	if !first.After(prev) {
		t.Fatalf("the run's time %v does not move on from %v", first, prev)
	}
	sc.callTime = time.Time{} // as OnCallsDone clears it before the next run
	if second := sc.now(); !second.After(first) {
		t.Fatalf("the next run's time %v does not move on from %v", second, first)
	}
}

// TestContextReceived checks Context.Received over HTTP/3: the zero time
// without Config.RecordReceived, and with it a time between the client's
// send and the handler's start that moves on from one request to the next,
// on the recycled requests of the default reuse too.
//
// The client's requests are sequential on one connection, so each is a run of
// QUIC's calls of its own and their times must move on even where the clock
// reads the same for two runs, as it does on Windows for requests within one
// tick.
func TestContextReceived(t *testing.T) {
	for _, record := range []bool{false, true} {
		received := make(chan time.Time, 1)
		url := startServer(t, Config{RecordReceived: record}, func(c *fibhttp.Context) {
			received <- c.Received()
			_ = c.Respond(stdhttp.StatusOK, "text/plain", []byte("ok"))
		})
		client := newClient(t, nil)
		var last time.Time
		for i := 0; i < 3; i++ {
			sent := time.Now()
			resp, err := client.Go(mustRequest(t, stdhttp.MethodGet, url+"/", nil)).Wait()
			if err != nil {
				t.Fatal(err)
			}
			readBody(t, resp)
			var got time.Time
			select {
			case got = <-received:
			case <-time.After(5 * time.Second):
				t.Fatalf("record=%v request %d: the handler did not run", record, i)
			}
			if !record {
				if !got.IsZero() {
					t.Errorf("off: Received %v, want the zero time", got)
				}
				continue
			}
			now := time.Now()
			if got.Before(sent) || got.After(now.Add(receivedSlack)) || !got.After(last) {
				t.Errorf("request %d: Received %v, sent at %v, previous %v", i, got, sent, last)
			}
			last = got
		}
	}
}
