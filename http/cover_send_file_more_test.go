//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"bytes"
	"errors"
	"io"
	"net"
	stdhttp "net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// cvSfFile is a file of n bytes in the test's temporary directory.
func cvSfFile(t *testing.T, n int) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, bytes.Repeat([]byte("f"), n), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// cvSfDone waits for a SendFile's done.
func cvSfDone(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("SendFile did not finish")
		return nil
	}
}

// cvSfDeadlineFails is a stream served outside this package, always above
// its limit, whose write deadline cannot be set.
type cvSfDeadlineFails struct{ cvRwNotifier }

func (s *cvSfDeadlineFails) SetWriteDeadline(time.Time) error { return errors.New("no deadline") }

// SendFile on a stream served outside this package, which has no connection:
// a range it refuses is reported from a goroutine of its own; a header an
// OnHeader hook may change is not shared with the send; and a stall bound
// whose write deadline cannot be set ends the send.
func TestCoverSendFileExternal(t *testing.T) {
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	done := make(chan error, 1)
	c := NewStreamContext(nil, req, new(cvWrStreamer))
	c.SendFile(nil, 0, 1, func(err error) { done <- err })
	if err := cvSfDone(t, done); err == nil {
		t.Fatal("a nil file was sent")
	}

	stream := new(cvWrStreamer)
	c = NewStreamContext(nil, req, stream)
	hooked := false
	c.OnHeader(func(int, stdhttp.Header) { hooked = true })
	c.SendFile(cvSfFile(t, 100), 0, 100, func(err error) { done <- err })
	if !hooked {
		t.Fatal("the OnHeader hook did not run")
	}
	if err := cvSfDone(t, done); err != nil {
		t.Fatalf("SendFile = %v", err)
	}

	// A stream that takes a response only whole has the file held with it,
	// and sent as the response ends.
	whole := new(cvWrStream)
	c = NewStreamContext(nil, req, whole)
	c.SendFile(cvSfFile(t, 100), 0, 100, func(err error) { done <- err })
	if err := cvSfDone(t, done); err != nil {
		t.Fatalf("SendFile to a whole stream = %v", err)
	}

	failing := &cvSfDeadlineFails{cvRwNotifier{above: true, notify: true}}
	c = NewStreamContext(nil, req, failing)
	c.SendFileStall(cvSfFile(t, sendFilePiece+10), 0, sendFilePiece+10, time.Second, func(err error) { done <- err })
	if err := cvSfDone(t, done); err == nil || err.Error() != "no deadline" {
		t.Fatalf("SendFileStall = %v", err)
	}
}

// A file queued on an HTTP/1 connection after the response's write deadline
// has passed is refused, before the header has gone and after, a piece at a
// time or whole, as a write that does not wait is.
func TestCoverSendFileHTTP1PastWriteDeadline(t *testing.T) {
	small := cvSfFile(t, minSendFileSize)
	large := cvSfFile(t, sendFileQueuePiece+10)
	results := make(chan error, 1)
	addr := serveHTTP1(t, func(c *Context) {
		f, n, stall := small, int64(minSendFileSize), time.Duration(0)
		switch c.Request.URL.Path {
		case "/committed":
			_, _ = c.WriteString("first")
			if err := c.FlushError(); err != nil {
				results <- err
				return
			}
		case "/pieces":
			f, n, stall = large, sendFileQueuePiece+10, time.Second
		case "/nowait":
			// Not a file: a write that does not wait, once the header has
			// gone, is refused all the same.
			_, _ = c.WriteString("first")
			_ = c.FlushError()
			_ = c.SetWriteDeadline(time.Now().Add(-time.Second))
			_, err := c.WriteNoWait([]byte("late"))
			results <- err
			return
		}
		if !c.Conn.QueuesFiles() {
			results <- os.ErrDeadlineExceeded
			_ = c.Respond(stdhttp.StatusOK, "text/plain", nil)
			return
		}
		_ = c.SetWriteDeadline(time.Now().Add(-time.Second))
		c.SendFileStall(f, 0, n, stall, func(err error) { results <- err })
	})
	for _, path := range []string{"/head", "/committed", "/pieces", "/nowait"} {
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		if _, err := io.WriteString(conn, "GET "+path+" HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		if err := cvSfDone(t, results); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("%s: SendFile = %v", path, err)
		}
		_ = conn.Close()
	}
}

// SetIdleTimeout is refused once the response has been written, and by a
// stream served outside this package that cannot take one, whatever the
// timeout, a negative one included.
func TestCoverSendFileIdleTimeoutRefused(t *testing.T) {
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	c := NewStreamContext(nil, req, new(cvWrStreamer))
	if err := c.SetIdleTimeout(-time.Second); err != stdhttp.ErrNotSupported {
		t.Fatalf("SetIdleTimeout = %v", err)
	}
	_ = c.Respond(stdhttp.StatusOK, "text/plain", nil)
	if err := c.SetIdleTimeout(time.Second); err != ErrResponseWritten {
		t.Fatalf("SetIdleTimeout after the response = %v", err)
	}
}
