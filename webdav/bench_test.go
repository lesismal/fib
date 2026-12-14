package webdav

import (
	"bytes"
	"fmt"
	"io"
	stdhttp "net/http"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// BenchmarkMemLSLookup measures a lookup among locks at growing counts: the
// path index should keep it flat.
func BenchmarkMemLSLookup(b *testing.B) {
	now := time.Unix(1_700_000_000, 0)
	for _, n := range []int{10, 1000, 100000} {
		b.Run(fmt.Sprintf("locks=%d", n), func(b *testing.B) {
			ls := NewMemLS()
			for i := range n {
				if _, err := ls.Create(now, LockDetails{Root: fmt.Sprintf("/dir%d/file", i), Duration: time.Hour, OwnerXML: "owner"}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if got := ls.Lookup(now, "/dir0/file", false); len(got) != 1 {
					b.Fatalf("%d locks cover the name", len(got))
				}
			}
		})
	}
}

// BenchmarkMemLSCreate measures a lock taken and released among growing
// counts: the path index and the expiry heap.
func BenchmarkMemLSCreate(b *testing.B) {
	now := time.Unix(1_700_000_000, 0)
	for _, n := range []int{10, 1000, 100000} {
		b.Run(fmt.Sprintf("locks=%d", n), func(b *testing.B) {
			ls := NewMemLS()
			for i := range n {
				if _, err := ls.Create(now, LockDetails{Root: fmt.Sprintf("/dir%d/file", i), Duration: time.Hour, OwnerXML: "owner"}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				token, err := ls.Create(now, LockDetails{Root: fmt.Sprintf("/new%d/file", i), Duration: time.Hour, OwnerXML: "owner"})
				if err != nil {
					b.Fatal(err)
				}
				if err := ls.Unlock(now, token); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkPut measures a 1 MiB PUT through the Handler, inline on the
// serving goroutine and offloaded to a pool: what the pool hop per gathered
// piece costs.
func BenchmarkPut(b *testing.B) {
	testOffload = false
	for _, tc := range []struct {
		name    string
		offload bool
	}{
		{"inline", false},
		{"offload", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			h := &Handler{FileSystem: NewMemFS()}
			if tc.offload {
				h.Offload = newTestPool(b, 4).offload
			}
			c := newClient(b, serve(b, h, fibhttp.DefaultConfig()), false)
			body := bytes.Repeat([]byte("x"), 1<<20)
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				req, err := stdhttp.NewRequest(stdhttp.MethodPut, c.base+"/f", bytes.NewReader(body))
				if err != nil {
					b.Fatal(err)
				}
				resp, err := c.c.Do(req)
				if err != nil {
					b.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != stdhttp.StatusCreated && resp.StatusCode != stdhttp.StatusNoContent {
					b.Fatalf("PUT answered %d", resp.StatusCode)
				}
			}
		})
	}
}
