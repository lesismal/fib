package httpflv

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/media/hub"
	"github.com/lesismal/fib/tlstest"
)

// TestPullRedirectHeaders checks that a redirect to another host does not
// carry the credentials of PullConfig.Header, while one to the same host
// does, that a redirect to another scheme or from https to http is
// refused, and that CheckRedirect sees each redirect and may change its
// header or refuse it.
func TestPullRedirectHeaders(t *testing.T) {
	a := hub.New(hub.Config{})
	defer a.Close()
	var mu sync.Mutex
	var seen []http.Header
	target := origin(t, Config{Hub: a}, nil, func(r *fibhttp.Router) {
		r.Get("/check.flv", func(c *fibhttp.Context) {
			mu.Lock()
			seen = append(seen, c.Request.Header.Clone())
			mu.Unlock()
			c.WriteHeader(http.StatusNotFound)
		})
	})
	_, port, _ := strings.Cut(target, ":")
	moved := func(loc string) func(*fibhttp.Context) {
		return func(c *fibhttp.Context) {
			c.Header().Set("Location", loc)
			c.WriteHeader(http.StatusFound)
		}
	}
	routes := func(r *fibhttp.Router) {
		r.Get("/cross.flv", moved("http://other.example:"+port+"/check.flv"))
		r.Get("/same.flv", moved("http://127.0.0.1:"+port+"/check.flv"))
		r.Get("/ftp.flv", moved("ftp://127.0.0.1/x"))
		r.Get("/down.flv", moved("http://127.0.0.1:"+port+"/check.flv"))
	}
	addr := origin(t, Config{Hub: a}, nil, routes)
	serverTLS, clientTLS, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	tlsAddr := origin(t, Config{Hub: a}, serverTLS, routes)

	e := run(t)
	// other.example is the target origin.
	dial := func(e *fib.Engine, network, addr string, timeout time.Duration, handler fib.Handler, done func(*fib.Connection, error)) error {
		if h, p, _ := strings.Cut(addr, ":"); h == "other.example" {
			addr = "127.0.0.1:" + p
		}
		return e.DialWithHandler(network, addr, timeout, handler, done)
	}
	header := http.Header{"Authorization": {"Bearer secret"}, "cookie": {"c=1"}, "X-Token": {"t"}}
	last := func() http.Header {
		mu.Lock()
		defer mu.Unlock()
		if len(seen) == 0 {
			t.Fatal("the target heard nothing")
		}
		return seen[len(seen)-1]
	}
	is404 := func(err error) bool {
		var se *StatusError
		return errors.As(err, &se) && se.StatusCode == http.StatusNotFound
	}
	expect := func(rawURL string, config PullConfig, want func(error) bool) {
		t.Helper()
		config.Engine, config.Dial, config.TLSConfig = e, dial, clientTLS
		if config.Header == nil {
			config.Header = header
		}
		_, done := pull(t, config, rawURL, nil, "")
		if err := done.wait(t); !want(err) {
			t.Fatalf("%s: %v", rawURL, err)
		}
	}

	expect("http://"+addr+"/cross.flv", PullConfig{}, is404)
	if h := last(); h.Get("Authorization") != "" || h.Get("Cookie") != "" || h.Get("X-Token") != "t" {
		t.Fatalf("cross-host redirect sent %v", h)
	}
	expect("http://"+addr+"/same.flv", PullConfig{}, is404)
	if h := last(); h.Get("Authorization") != "Bearer secret" || h.Get("Cookie") != "c=1" || h.Get("X-Token") != "t" {
		t.Fatalf("same-host redirect sent %v", h)
	}
	if header.Get("Authorization") == "" || len(header) != 3 {
		t.Fatal("PullConfig.Header changed")
	}
	expect("http://"+addr+"/ftp.flv", PullConfig{}, func(err error) bool { return err == ErrRedirectRefused })
	expect("https://"+tlsAddr+"/down.flv", PullConfig{}, func(err error) bool { return err == ErrRedirectRefused })

	// CheckRedirect puts a token back, and sees where the pull has been.
	var via []*url.URL
	expect("http://"+addr+"/cross.flv", PullConfig{CheckRedirect: func(next *url.URL, h http.Header, v []*url.URL) error {
		if next.Host != "other.example:"+port || h.Get("Authorization") != "" {
			t.Errorf("CheckRedirect: %v %v", next, h)
		}
		h.Set("Authorization", "Bearer edge")
		via = v
		return nil
	}}, is404)
	if h := last(); h.Get("Authorization") != "Bearer edge" {
		t.Fatalf("CheckRedirect's header not sent: %v", h)
	}
	if len(via) != 1 || via[0].String() != "http://"+addr+"/cross.flv" {
		t.Fatalf("via %v", via)
	}
	refused := errors.New("refused")
	expect("http://"+addr+"/same.flv", PullConfig{CheckRedirect: func(*url.URL, http.Header, []*url.URL) error { return refused }},
		func(err error) bool { return err == refused })
}
