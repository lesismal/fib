//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package socks_test

import (
	"bytes"
	stdhttp "net/http"
	"testing"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/socks"
)

// benchEngine starts an engine for a benchmark, as run does for a test.
func benchEngine(b *testing.B) *fib.Engine {
	b.Helper()
	config := fib.DefaultConfig()
	config.Name = "socks-bench"
	engine, err := fib.New(config)
	if err != nil {
		b.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	b.Cleanup(func() {
		engine.Stop()
		<-done
		_ = engine.Close()
	})
	return engine
}

// benchServe is serve for a benchmark: it starts an engine serving the
// handlers, and returns the address each listens on.
func benchServe(b *testing.B, handlers ...fib.Handler) []string {
	b.Helper()
	bindings := make([]fib.Binding, len(handlers))
	for i, h := range handlers {
		bindings[i] = fib.Binding{Addr: "127.0.0.1:0", Handler: h}
	}
	config := fib.DefaultConfig()
	config.Name = "socks-bench-serve"
	engine, err := fib.New(config, bindings...)
	if err != nil {
		b.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	b.Cleanup(func() {
		engine.Stop()
		<-done
		_ = engine.Close()
	})
	addrs := make([]string, len(handlers))
	for i := range handlers {
		a, err := engine.BindingAddrs(i)
		if err != nil {
			b.Fatal(err)
		}
		addrs[i] = a[0].String()
	}
	return addrs
}

// BenchmarkProxyRelay measures what a SOCKS5 proxy relays for an HTTP
// response of 64 KiB: the proxy copies the request to the target and the
// response back, over connections kept alive.
func BenchmarkProxyRelay(b *testing.B) {
	body := bytes.Repeat([]byte("x"), 64<<10)
	target := fibhttp.NewHandler(fibhttp.HandlerFunc(func(c *fibhttp.Context) {
		_ = c.Respond(stdhttp.StatusOK, "application/octet-stream", body)
	}))
	addrs := benchServe(b, socks.NewServer(socks.Config{}), target)
	proxy, err := socks.ParseURL("socks5h://" + addrs[0])
	if err != nil {
		b.Fatal(err)
	}
	config := fibhttp.DefaultClientConfig()
	config.Dial = proxy.Dial
	client := fibhttp.NewClient(benchEngine(b), config)
	b.Cleanup(client.Close)
	url := "http://" + addrs[1] + "/"
	fetch := func(b *testing.B) {
		b.Helper()
		req, err := stdhttp.NewRequest(stdhttp.MethodGet, url, nil)
		if err != nil {
			b.Fatal(err)
		}
		resp, err := client.Go(req).Wait()
		if err != nil {
			b.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	// Warm the connection up, so that the proxy's allocation for it is out
	// of the measurement.
	fetch(b)
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		fetch(b)
	}
}

// BenchmarkProxyConnect measures the proxy's work for one connection: the
// SOCKS5 greeting, the CONNECT request and the relay it starts, each request
// asking for its connection to be closed.
func BenchmarkProxyConnect(b *testing.B) {
	target := fibhttp.NewHandler(fibhttp.HandlerFunc(func(c *fibhttp.Context) {
		_ = c.Respond(stdhttp.StatusOK, "text/plain", []byte("ok"))
	}))
	addrs := benchServe(b, socks.NewServer(socks.Config{}), target)
	proxy, err := socks.ParseURL("socks5h://" + addrs[0])
	if err != nil {
		b.Fatal(err)
	}
	config := fibhttp.DefaultClientConfig()
	config.Dial = proxy.Dial
	client := fibhttp.NewClient(benchEngine(b), config)
	b.Cleanup(client.Close)
	url := "http://" + addrs[1] + "/"
	b.ReportAllocs()
	for b.Loop() {
		req, err := stdhttp.NewRequest(stdhttp.MethodGet, url, nil)
		if err != nil {
			b.Fatal(err)
		}
		req.Close = true
		resp, err := client.Go(req).Wait()
		if err != nil {
			b.Fatal(err)
		}
		_ = resp.Body.Close()
	}
}
