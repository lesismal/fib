package http3

import (
	stdhttp "net/http"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// TestContextReceived checks Context.Received over HTTP/3: the zero time
// without Config.RecordReceived, and with it a time between the client's
// send and the handler's start that moves on from one request to the next,
// on the recycled requests of the default reuse too.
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
			if got.Before(sent) || got.After(time.Now()) || !got.After(last) {
				t.Errorf("request %d: Received %v, sent at %v, previous %v", i, got, sent, last)
			}
			last = got
		}
	}
}
