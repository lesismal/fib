package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	stdhttp "net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
)

// startEngine runs e and returns its first listener's address.
func startEngine(t *testing.T, e *fib.Engine) string {
	t.Helper()
	runDone := make(chan error, 1)
	go func() { runDone <- e.Run() }()
	t.Cleanup(func() {
		e.Stop()
		select {
		case <-runDone:
		case <-time.After(10 * time.Second):
			t.Error("engine did not stop")
		}
	})
	addrs, err := e.ListenAddrs()
	if err != nil || len(addrs) == 0 {
		t.Fatalf("listen addrs: %v %v", addrs, err)
	}
	return addrs[0].String()
}

// upstream serves what /proxy and /fanout call: /echo hashes a body, /big
// answers 1 MiB, /item answers a small JSON object.
func upstream(t *testing.T, big []byte) string {
	t.Helper()
	h := fibhttp.HandlerFunc(func(c *fibhttp.Context) {
		switch c.Request.URL.Path {
		case "/echo":
			sum := sha256.New()
			var n int64
			c.OnBody(func(data []byte, fin bool, err error) {
				if err != nil {
					return
				}
				sum.Write(data)
				n += int64(len(data))
				if fin {
					_ = c.String(stdhttp.StatusOK, "%d %x\n", n, sum.Sum(nil))
				}
			})
		case "/big":
			_ = c.Respond(stdhttp.StatusOK, "application/octet-stream", big)
		case "/item":
			_ = c.String(stdhttp.StatusOK, "{\"i\":%s}\n", c.Query("i"))
		default:
			_ = c.String(stdhttp.StatusNotFound, "no\n")
		}
	})
	e, err := fib.New(fib.DefaultConfig(), fib.Binding{Addr: "127.0.0.1:0", Handler: fibhttp.NewHandler(h)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return "http://" + startEngine(t, e)
}

func TestRecipes(t *testing.T) {
	big := make([]byte, 1<<20)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	bigSum := fmt.Sprintf("%d %x\n", len(big), sha256.Sum256(big))
	eventInterval = 20 * time.Millisecond

	dir := t.TempDir()
	s, err := newServer("127.0.0.1:0", upstream(t, big), dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	base := "http://" + startEngine(t, s.engine)
	client := &stdhttp.Client{Timeout: 20 * time.Second}

	do := func(t *testing.T, method, path string, body []byte) (int, string) {
		t.Helper()
		var r io.Reader
		if body != nil {
			r = bytes.NewReader(body)
		}
		req, err := stdhttp.NewRequest(method, base+path, r)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(b)
	}

	t.Run("upload", func(t *testing.T) {
		for _, body := range [][]byte{[]byte("small"), big} {
			want := fmt.Sprintf("%d %x\n", len(body), sha256.Sum256(body))
			if code, got := do(t, "POST", "/upload", body); code != 200 || got != want {
				t.Fatalf("%d bytes: %d %q, want %q", len(body), code, got, want)
			}
		}
	})
	t.Run("save", func(t *testing.T) {
		if code, got := do(t, "PUT", "/files/a.bin", big[:100<<10]); code/100 != 2 {
			t.Fatalf("%d %q", code, got)
		}
		fi, err := os.Stat(filepath.Join(dir, "a.bin"))
		if err != nil || fi.Size() != 100<<10 {
			t.Fatalf("stored: %v %v", fi, err)
		}
	})
	t.Run("json", func(t *testing.T) {
		small := `{"a":1}`
		large := `{"a":"` + strings.Repeat("x", 10<<10) + `"}` // past the 4 KiB threshold: streamed
		for _, body := range []string{small, large} {
			if code, got := do(t, "POST", "/json", []byte(body)); code != 200 || strings.TrimSpace(got) != body {
				t.Fatalf("%d bytes: %d %.60q", len(body), code, got)
			}
		}
	})
	t.Run("proxy", func(t *testing.T) {
		if code, got := do(t, "POST", "/proxy/echo", big); code != 200 || got != bigSum {
			t.Fatalf("upload: %d %q, want %q", code, got, bigSum)
		}
		if code, got := do(t, "GET", "/proxy/big", nil); code != 200 || got != string(big) {
			t.Fatalf("download: %d, %d bytes", code, len(got))
		}
	})
	t.Run("fanout", func(t *testing.T) {
		want := `[{"i":0},{"i":1},{"i":2}]`
		if code, got := do(t, "GET", "/fanout", nil); code != 200 || got != want {
			t.Fatalf("%d %q, want %q", code, got, want)
		}
	})
	t.Run("slow", func(t *testing.T) {
		if code, got := do(t, "GET", "/slow?id=7", nil); code != 200 || got != "item 7\n" {
			t.Fatalf("%d %q", code, got)
		}
	})
	t.Run("events", func(t *testing.T) {
		resp, err := client.Get(base + "/events")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		r := bufio.NewReader(resp.Body)
		for i := 0; i < 2; i++ {
			line, err := r.ReadString('\n')
			if err != nil || !strings.HasPrefix(line, "data: ") {
				t.Fatalf("event %d: %q %v", i, line, err)
			}
			if _, err := strconv.Atoi(strings.TrimSpace(line[len("data: "):])); err != nil {
				t.Fatalf("event %d: %q", i, line)
			}
			if _, err := r.ReadString('\n'); err != nil { // the blank line
				t.Fatal(err)
			}
		}
	})
}
