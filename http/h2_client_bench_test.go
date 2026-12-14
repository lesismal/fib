//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	stdtls "crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/http/httptest"
	"testing"
)

// BenchmarkClientHTTP2Streams measures a client connection with many requests
// in flight: one fib client to net/http's HTTP/2 server, a batch of n requests
// sent together and waited for, over one connection.
func BenchmarkClientHTTP2Streams(b *testing.B) {
	for _, n := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("streams=%d", n), func(b *testing.B) {
			ts := httptest.NewUnstartedServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = w.Write([]byte("ok"))
			}))
			ts.EnableHTTP2 = true
			ts.StartTLS()
			b.Cleanup(ts.Close)
			pool := x509.NewCertPool()
			pool.AddCert(ts.Certificate())
			config := DefaultClientConfig()
			config.TLSConfig = &stdtls.Config{RootCAs: pool}
			config.MaxConnsPerHost = 1
			client := NewClient(benchEngine(b), config)
			b.Cleanup(client.Close)
			requests := make([]*stdhttp.Request, n)
			for i := range requests {
				req, err := stdhttp.NewRequest(stdhttp.MethodGet, fmt.Sprintf("%s/?i=%d", ts.URL, i), nil)
				if err != nil {
					b.Fatal(err)
				}
				requests[i] = req
			}
			// One batch before the timer: the connection and its settings
			// are the setup's, not the measured work.
			if err := benchBatch(client, requests); err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(n), "streams/op")
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := benchBatch(client, requests); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// benchBatch sends every request before waiting for any, so that they are in
// flight together.
func benchBatch(client *Client, requests []*stdhttp.Request) error {
	futures := make([]*Future, len(requests))
	for i, req := range requests {
		futures[i] = client.Go(req)
	}
	for _, f := range futures {
		resp, err := f.Wait()
		if err != nil {
			return err
		}
		if err := drain(resp); err != nil {
			return err
		}
	}
	return nil
}

// drain reads and closes a response's body.
func drain(resp *stdhttp.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}
	_, err := io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return err
}
