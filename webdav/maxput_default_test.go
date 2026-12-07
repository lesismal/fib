package webdav

import (
	"bufio"
	"fmt"
	"net"
	stdhttp "net/http"
	"strings"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// TestMaxPutBytesDefault checks that a Handler that leaves MaxPutBytes zero
// bounds a PUT's body at DefaultMaxPutBytes, and one that sets it below
// zero does not bound it.
func TestMaxPutBytesDefault(t *testing.T) {
	for _, tc := range []struct {
		set, want int64
	}{
		{0, DefaultMaxPutBytes},
		{-1, 0},
		{1 << 20, 1 << 20},
	} {
		if got := (&Handler{MaxPutBytes: tc.set}).maxPutBytes(); got != tc.want {
			t.Errorf("MaxPutBytes %d: bound %d, want %d", tc.set, got, tc.want)
		}
	}

	// A PUT that declares one byte past the default is answered 413 from
	// its header, with none of its body sent.
	for _, set := range []int64{0, -1} {
		fs, err := NewDir(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = fs.Close() })
		config := fibhttp.DefaultConfig()
		config.StreamRequestBody = true
		config.MaxStreamedBodyBytes = 0
		// The handler runs on the header, as it does for a client that
		// waits for 100 Continue, so the bound is checked before any body.
		config.StreamRequestBodyAtHeader = func(*stdhttp.Request) bool { return true }
		base := serve(t, &Handler{FileSystem: fs, MaxPutBytes: set}, config)
		conn, err := net.DialTimeout("tcp", strings.TrimPrefix(base, "http://"), testTimeout)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		fmt.Fprintf(conn, "PUT /big HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n", int64(DefaultMaxPutBytes)+1)
		resp, err := stdhttp.ReadResponse(bufio.NewReader(conn), nil)
		_ = conn.Close()
		switch {
		case set == 0 && (err != nil || resp.StatusCode != stdhttp.StatusRequestEntityTooLarge):
			t.Fatalf("default bound: %v %v, want 413", resp, err)
		case set < 0 && err == nil && resp.StatusCode == stdhttp.StatusRequestEntityTooLarge:
			t.Fatal("no bound: answered 413")
		}
	}
}
