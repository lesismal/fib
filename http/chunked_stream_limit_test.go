package http

import (
	"bytes"
	"errors"
	"fmt"
	stdhttp "net/http"
	"testing"
	"time"
)

// TestChunkedBodyPastMaxBodyBytesStreams sends a chunked body whose first
// chunk declares more than MaxBodyBytes before the threshold of it has
// arrived: such a body is past the threshold too, so it streams to its
// handler, bounded by MaxStreamedBodyBytes, as a Content-Length past the
// threshold does, rather than being refused by the limit on bodies held
// whole. Where MaxBodyBytes is below the threshold, the body could not have
// streamed by then, and it is still refused.
func TestChunkedBodyPastMaxBodyBytesStreams(t *testing.T) {
	serve := func(t *testing.T, config Config) string {
		return serveStreamingServer(t, config, func(c *Context) {
			collectBody(func(c *Context, total int64, _ []byte, err error) {
				if errors.Is(err, ErrBodyTooLarge) {
					_ = c.Respond(stdhttp.StatusRequestEntityTooLarge, "text/plain", []byte("too large"))
					return
				}
				if err != nil {
					t.Errorf("reading the body: %v", err)
				}
				_ = c.Respond(stdhttp.StatusOK, "text/plain", fmt.Appendf(nil, "%d", total))
			})(c)
		})
	}
	send := func(t *testing.T, addr string, size int) (int, string) {
		conn := dialRaw(t, addr)
		// The chunk's size line goes first, alone, so that the server frames
		// the request before the threshold of its body has arrived.
		conn.send("POST /up HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n" +
			fmt.Sprintf("%x\r\n", size))
		time.Sleep(20 * time.Millisecond)
		conn.send(string(bytes.Repeat([]byte("a"), size)) + "\r\n0\r\n\r\n")
		resp, body := conn.response(stdhttp.MethodPost)
		return resp.StatusCode, body
	}

	config := streamingConfig() // a 1 KiB threshold
	config.MaxBodyBytes = 4 << 10
	config.MaxStreamedBodyBytes = 64 << 10
	addr := serve(t, config)
	if status, body := send(t, addr, 10<<10); status != stdhttp.StatusOK || body != "10240" {
		t.Errorf("a 10 KiB chunk: %d %q, want 200 \"10240\"", status, body)
	}
	if status, _ := send(t, addr, 100<<10); status != stdhttp.StatusRequestEntityTooLarge {
		t.Errorf("a 100 KiB chunk past MaxStreamedBodyBytes: %d, want 413", status)
	}

	config = streamingConfig()
	config.StreamRequestBodyThreshold = 8 << 10
	config.MaxBodyBytes = 4 << 10
	addr = serve(t, config)
	if status, _ := send(t, addr, 6<<10); status != stdhttp.StatusRequestEntityTooLarge {
		t.Errorf("a 6 KiB chunk past MaxBodyBytes and below the threshold: %d, want 413", status)
	}
}
