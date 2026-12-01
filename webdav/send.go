//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path"
	"strconv"
	"strings"

	stdhttp "net/http"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
)

// sendChunk is how much of a file that is not an *os.File GET reads and
// writes at a time, with Handler.Offload.
const sendChunk = 32 << 10

// errProbe is what a rangeProbe answers a read with: ServeContent has
// decided what to send by then, and the Handler sends it itself.
var errProbe = errors.New("webdav: probe")

// rangeProbe is the content ServeContent is given to settle a GET's
// preconditions and range without reading the file: it knows the size, and
// records where ServeContent seeks to.
type rangeProbe struct {
	size   int64
	offset int64
}

func (p *rangeProbe) Read([]byte) (int, error) { return 0, errProbe }

func (p *rangeProbe) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += p.offset
	case io.SeekEnd:
		offset += p.size
	}
	if offset < 0 || offset > p.size {
		return 0, errors.New("webdav: seek out of range")
	}
	p.offset = offset
	return offset, nil
}

// recorder is the ResponseWriter ServeContent answers a rangeProbe into.
type recorder struct {
	header stdhttp.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() stdhttp.Header { return r.header }

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}

func (r *recorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = stdhttp.StatusOK
	}
	return r.body.Write(p)
}

// probe answers what ServeContent would for the file info describes: its
// status and header, the body of an answer without the file (304, 412,
// 416), and the range of the file to send for 200 and 206. A request for
// several ranges is answered as one for the whole file, which RFC 9110
// (14.2) allows, so that the file goes in one piece.
func probe(c *fibhttp.Context, name string, info os.FileInfo, etag string) (rec *recorder, offset, n int64) {
	req := c.Request
	for {
		rec = &recorder{header: stdhttp.Header{
			"Etag":         {etag},
			"Content-Type": {contentType(name)},
		}}
		p := &rangeProbe{size: info.Size()}
		stdhttp.ServeContent(rec, req, path.Base(name), info.ModTime(), p)
		if strings.HasPrefix(rec.header.Get("Content-Type"), "multipart/") {
			req = req.Clone(req.Context())
			req.Header.Del("Range")
			continue
		}
		if rec.status == stdhttp.StatusOK || rec.status == stdhttp.StatusPartialContent {
			n, _ = strconv.ParseInt(rec.header.Get("Content-Length"), 10, 64)
			return rec, p.offset, n
		}
		return rec, 0, 0
	}
}

// sendFile answers GET or HEAD of a file with Handler.Offload: the
// preconditions and range settled as ServeContent settles them, and the file
// sent by Context.SendFile when it is an *os.File or wraps one, or else
// read and written sendChunk at a time, paced by the client. It owns f,
// and closes it once the response no longer needs it.
func (h *Handler) sendFile(c *fibhttp.Context, name string, info os.FileInfo, f File) {
	rec, offset, n := probe(c, name, info, etagOf(info))
	if rec.status != stdhttp.StatusOK && rec.status != stdhttp.StatusPartialContent {
		_ = f.Close()
		header := rec.header
		if rec.body.Len() == 0 {
			header.Del("Content-Type")
		}
		_ = c.WriteResponse(fibhttp.Response{StatusCode: rec.status, Header: header, Body: rec.body.Bytes()})
		return
	}
	for k, v := range rec.header {
		c.Header()[k] = v
	}
	if rec.status != stdhttp.StatusOK {
		c.WriteHeader(rec.status)
	}
	if ff, ok := f.(fib.File); ok {
		c.SendFile(ff, offset, n, func(error) { _ = f.Close() })
		return
	}
	if c.Request.Method == stdhttp.MethodHead || n == 0 {
		_ = f.Close()
		return
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		_ = f.Close()
		h.fail(c, err)
		return
	}
	h.pumpFile(c, f, n)
}

// pumpFile writes n bytes of f, from where it is, as the client takes them:
// a piece at a time with WriteNoWait, waiting for OnWritable, with no
// goroutine held, while the client is behind, and going on through Offload.
// A file that turns out shorter ends the response short, which closes an
// HTTP/1 connection or resets a stream, as SendFile does.
func (h *Handler) pumpFile(c *fibhttp.Context, f File, n int64) {
	c.Retain()
	buf := make([]byte, min(n, sendChunk))
	done := func() {
		_ = f.Close()
		c.Release()
	}
	var pump func()
	resume := func(err error) {
		if err != nil {
			done()
			return
		}
		h.runOr(c, pump, func(err error) {
			if h.Logger != nil {
				h.Logger(c, err)
			}
			go done()
		})
	}
	pump = func() {
		for n > 0 {
			if c.Err() != nil {
				done()
				return
			}
			k, err := io.ReadFull(f, buf[:min(n, int64(len(buf)))])
			if k > 0 {
				n -= int64(k)
				above, werr := c.WriteNoWait(buf[:k])
				if werr != nil {
					done()
					return
				}
				if err == nil && n > 0 && above && c.OnWritable(resume) {
					return
				}
			}
			if err != nil {
				if h.Logger != nil {
					h.Logger(c, err)
				}
				done()
				return
			}
		}
		done()
	}
	pump()
}
