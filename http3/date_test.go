//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http3

import (
	stdhttp "net/http"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/http3/qpack"
	"github.com/lesismal/fib/internal/httpdate"
)

// handlerDate is the Date the date test's handler sets on the paths that set
// one.
const handlerDate = "Sun, 06 Nov 1994 08:49:37 GMT"

// dateHandler answers each of the ways a response leaves the server: whole
// through WriteResponse, whole from what the ResponseWriter methods buffered,
// and streamed after a Flush, each with or without a Date of its own.
func dateHandler(c *fibhttp.Context) {
	own := c.Request.URL.Query().Get("own") != ""
	switch c.Request.URL.Path {
	case "/response":
		header := stdhttp.Header{"Content-Type": {"text/plain"}}
		if own {
			header.Set("Date", handlerDate)
		}
		_ = c.WriteResponse(fibhttp.Response{StatusCode: stdhttp.StatusOK, Header: header, Body: []byte("ok")})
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
}

// Every response carries one date field by default, whichever way it is
// written and with the QPACK dynamic table off or on; one the handler sets is
// sent in its place; and DisableDefaultDate leaves the server's out.
func TestDefaultDate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config Config
		table  bool
	}{
		{name: "default"},
		{name: "QPACKTable", config: Config{QPACKTableCapacity: 4096}, table: true},
		{name: "DisableDefaultDate", config: Config{DisableDefaultDate: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := startServer(t, tc.config, dateHandler)
			client := newClient(t, func(config *ClientConfig) {
				if tc.table {
					config.QPACKTableCapacity = 4096
				}
			})
			for _, path := range []string{"/response", "/buffered", "/streamed"} {
				for _, own := range []bool{false, true} {
					url := base + path
					if own {
						url += "?own=1"
					}
					resp, err := client.Go(mustRequest(t, stdhttp.MethodGet, url, nil)).Wait()
					if err != nil {
						t.Fatalf("%s: %v", url, err)
					}
					if body := readBody(t, resp); body != "ok" {
						t.Fatalf("%s: body %q", url, body)
					}
					dates := resp.Header["Date"]
					switch {
					case own:
						if len(dates) != 1 || dates[0] != handlerDate {
							t.Errorf("%s: Date %q, want the handler's alone", url, dates)
						}
					case tc.config.DisableDefaultDate:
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
		})
	}
}

// Without a dynamic table the date field is a literal that refers to the
// static table's name, date at index 6, encoded as qpack.AppendField encodes
// it, and taken from what was encoded for that second.
func TestDateFieldLine(t *testing.T) {
	var enc *qpack.Encoder
	sec, block := enc.Begin(nil, 0)
	if !sec.NoTable() {
		t.Fatal("a nil encoder's section has a table")
	}
	block = appendDate(&sec, block)
	line := block[len(qpack.Prefix):]
	if line[0] != 0x50|6 {
		t.Fatalf("first byte %#x, want a literal with static name reference 6 (0x56)", line[0])
	}
	var fields []qpack.HeaderField
	if err := qpack.Decode(block, 1<<10, func(f qpack.HeaderField) error {
		fields = append(fields, f)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 1 || fields[0].Name != "date" || len(fields[0].Value) != httpdate.Len {
		t.Fatalf("decoded %q", fields)
	}
	if want := qpack.AppendField(nil, "date", fields[0].Value, false); string(line) != string(want) {
		t.Fatalf("line % x, want % x", line, want)
	}
	if size := len(line); size > 26 {
		t.Fatalf("date field line of %d bytes", size)
	}
}
