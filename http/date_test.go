//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"io"
	stdhttp "net/http"
	"testing"
	"time"

	fibtls "github.com/lesismal/fib/tls"
	"github.com/lesismal/fib/tlstest"
)

// handlerDate is the Date the date tests' handler sets on the paths that set
// one.
const handlerDate = "Sun, 06 Nov 1994 08:49:37 GMT"

// dateHandler answers each of the ways a response leaves the server: whole
// through WriteResponse, whole from what the ResponseWriter methods buffered,
// and streamed after a Flush, each with or without a Date of its own.
func dateHandler() Handler {
	return HandlerFunc(func(c *Context) {
		own := c.Request.URL.Query().Get("own") != ""
		switch c.Request.URL.Path {
		case "/response":
			header := stdhttp.Header{"Content-Type": {"text/plain"}}
			if own {
				header.Set("Date", handlerDate)
			}
			_ = c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Header: header, Body: []byte("ok")})
		case "/buffered":
			if own {
				c.Header().Set("Date", handlerDate)
			}
			_, _ = c.WriteString("ok")
		case "/streamed":
			if own {
				c.Header().Set("Date", handlerDate)
			}
			_, _ = c.WriteString("o")
			c.Flush()
			_, _ = c.WriteString("k")
		}
	})
}

// checkDates asks client for every path of dateHandler, and checks that each
// response carries one Date: the handler's where it set one, and otherwise
// a valid one of the server's, or none when the server adds none.
func checkDates(t *testing.T, client *stdhttp.Client, base string, proto int, serverDate bool) {
	t.Helper()
	for _, path := range []string{"/response", "/buffered", "/streamed"} {
		for _, own := range []bool{false, true} {
			url := base + path
			if own {
				url += "?own=1"
			}
			resp, err := client.Get(url)
			if err != nil {
				t.Fatalf("%s: %v", url, err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.ProtoMajor != proto || string(body) != "ok" {
				t.Fatalf("%s: %s, body %q", url, resp.Proto, body)
			}
			dates := resp.Header["Date"]
			switch {
			case own:
				if len(dates) != 1 || dates[0] != handlerDate {
					t.Errorf("%s: Date %q, want the handler's alone", url, dates)
				}
			case !serverDate:
				if len(dates) != 0 {
					t.Errorf("%s: Date %q, want none", url, dates)
				}
			case len(dates) != 1:
				t.Errorf("%s: Date %q, want one", url, dates)
			default:
				date, err := stdhttp.ParseTime(dates[0])
				if err != nil || time.Since(date).Abs() > time.Minute {
					t.Errorf("%s: Date %q: %v", url, dates[0], err)
				}
			}
		}
	}
}

// Every response carries one Date by default, on HTTP/1 and HTTP/2 alike,
// whichever way it is written; one the handler sets is sent in its place;
// and DisableDefaultDate leaves the server's out on both.
func TestDefaultDate(t *testing.T) {
	serverTLS, clientTLS, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	for _, disable := range []bool{false, true} {
		config := DefaultConfig()
		config.DisableDefaultDate = disable
		name := "default"
		if disable {
			name = "DisableDefaultDate"
		}
		t.Run(name+"/HTTP1", func(t *testing.T) {
			addr := serve(t, NewHandlerWithConfig(config, dateHandler()))
			client := &stdhttp.Client{Timeout: 10 * time.Second, Transport: &stdhttp.Transport{}}
			defer client.CloseIdleConnections()
			checkDates(t, client, "http://"+addr, 1, !disable)
		})
		t.Run(name+"/HTTP2", func(t *testing.T) {
			addr := serve(t, fibtls.NewServer(ConfigureTLS(serverTLS.Clone()), NewHandlerWithConfig(config, dateHandler())))
			client := &stdhttp.Client{
				Timeout:   10 * time.Second,
				Transport: &stdhttp.Transport{TLSClientConfig: clientTLS.Clone(), ForceAttemptHTTP2: true},
			}
			defer client.CloseIdleConnections()
			checkDates(t, client, "https://"+addr, 2, !disable)
		})
	}
}

// The date field counts toward the header list a client bounds with
// SETTINGS_MAX_HEADER_LIST_SIZE: a response that fits only without it is
// refused, as one whose own fields are too large is.
func TestH2DefaultDateCountsTowardHeaderList(t *testing.T) {
	addr := serve(t, NewHandler(HandlerFunc(func(c *Context) {
		_, _ = c.WriteString("ok")
	})))
	// :status 200 and content-length 2 fit in 32+10 + 32+15 = 89 bytes; the
	// date takes 32+4+29 = 65 more.
	tc := dialH2(t, addr, [2]uint32{uint32(h2SettingMaxHeaderListSize), 100})
	tc.headers(1, true, get("/")...)
	for st := tc.stream(1); !st.done; {
		if f := tc.read(); f.typ == h2FrameHeaders {
			t.Fatalf("a header past the client's limit was sent: %v", f.fields)
		}
	}
	if st := tc.stream(1); !st.resetSet || st.reset != H2InternalError {
		t.Fatalf("stream 1: reset %v (set %v), want INTERNAL_ERROR", st.reset, st.resetSet)
	}
}
