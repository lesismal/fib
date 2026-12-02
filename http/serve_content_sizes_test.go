package http

import (
	"fmt"
	stdhttp "net/http"
	"os"
	"testing"
	"time"
)

// TestServeContentSizes serves files on both sides of ReadFrom's sendfile
// floor and of the body held whole, through http.ServeContent over HTTP/1,
// closing each file as a handler does once ServeContent returns. On Windows
// a file of 16 to 64 KiB, held to go with the header, reached TransmitFile
// only after ReadFrom had seeked past it, and the client got the header and
// no body.
func TestServeContentSizes(t *testing.T) {
	sizes := []int{1 << 10, minSendFileSize - 1, minSendFileSize, 32 << 10, maxHeldBody, maxHeldBody + 1, 256 << 10}
	paths := map[int]string{}
	files := map[int][]byte{}
	for _, n := range sizes {
		paths[n], files[n] = randomFile(t, n)
	}
	addr := serve(t, NewHandler(HandlerFunc(func(c *Context) {
		var n int
		_, _ = fmt.Sscanf(c.Request.URL.Path, "/%d", &n)
		f, err := os.Open(paths[n])
		if err != nil {
			c.WriteHeader(404)
			return
		}
		defer f.Close()
		c.Header().Set("Content-Type", "application/octet-stream")
		stdhttp.ServeContent(c, c.Request, "f", time.Time{}, f)
	})))
	client := &stdhttp.Client{Timeout: 10 * time.Second, Transport: &stdhttp.Transport{}}
	defer client.CloseIdleConnections()
	for _, n := range sizes {
		req, _ := stdhttp.NewRequest("GET", fmt.Sprintf("http://%s/%d", addr, n), nil)
		resp, body := do(t, client, req)
		if resp.StatusCode != 200 || body != string(files[n]) {
			t.Fatalf("%d bytes: status %d, got %d bytes, or they differ", n, resp.StatusCode, len(body))
		}
	}
}
