//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http3

import (
	"fmt"
	stdhttp "net/http"
	"strconv"

	"github.com/lesismal/fib/bufferpool"
	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/http3/qpack"
)

// A response written through Context's ResponseWriter methods streams once
// it outgrows what those methods hold back, or is flushed: requestStream is
// an http.ResponseStreamer, which sends its header in a HEADERS frame of its
// own, each piece of its body in a DATA frame as it is written, and its end
// as the stream's FIN, behind the trailers if it has any.

// maxUnsentOutput is how much of a streaming response's body may wait in its
// QUIC stream, held back by flow or congestion control, before the handler
// writing it waits for the client to take some. A write is cut into pieces of
// this size, so that the wait comes before more is copied in.
const maxUnsentOutput = 64 << 10

// maxDataChunk is how much body a DATA frame's buffer holds: the wait above,
// less room for the frame's own header. The buffer is then exactly the pool's
// 64KiB class rather than the next one up, which the frame header alone would
// have taken it past: the class is a power of two, so 64KiB of body would cost
// 128KiB.
const maxDataChunk = maxUnsentOutput - 16

// BeginResponse sends the header of a response whose body follows through
// WriteBody, leaving the stream open for it.
func (rs *requestStream) BeginResponse(req *stdhttp.Request, status int, header stdhttp.Header) error {
	// The header is the write the connection was told to expect.
	defer rs.writeDone()
	if status < 200 || status > 999 {
		return fmt.Errorf("http3: invalid status code %d", status)
	}
	var list headerList
	weight, err := checkHeaderSize(header, isContentLength, &list)
	if err != nil {
		return err
	}
	date := rs.defaultDate(header)
	if max, limited := rs.fieldLimit(); limited {
		size := uint64(statusSize) + weight
		if n := declaredLength(header); n >= 0 && status != stdhttp.StatusNoContent && status != stdhttp.StatusNotModified {
			size += lengthSize(n)
		}
		if date {
			size += dateSize
		}
		if size > max {
			return errFieldSectionTooLarge
		}
	}
	rs.mu.Lock()
	switch {
	case rs.responded:
		rs.mu.Unlock()
		return fibhttp.ErrResponseWritten
	case rs.closed:
		err := rs.closedErrLocked()
		rs.mu.Unlock()
		return err
	}
	rs.responded, rs.streaming = true, true
	rs.mu.Unlock()
	sec, block := beginFields(rs.encoder(), rs.s.ID())
	var digits [20]byte
	block = sec.Append(block, ":status", string(strconv.AppendInt(digits[:0], int64(status), 10)), false)
	if n := declaredLength(header); n >= 0 && status != stdhttp.StatusNoContent && status != stdhttp.StatusNotModified {
		block = sec.Append(block, "content-length", string(strconv.AppendInt(digits[:0], n, 10)), false)
	}
	if date {
		block = appendDate(&sec, block)
	}
	block = appendHeaderList(&sec, block, header, isContentLength, &list)
	block = sec.End(block)
	// The stream takes out over, as the buffer it sends from until the
	// client has acknowledged it.
	out := appendHeadersFrame(bufferpool.Get(len(block) + 16)[:0], block)
	bufferpool.Put(block)
	if err := rs.s.WriteOwned(out, false); err != nil {
		return rs.closedErr()
	}
	return nil
}

// WriteBody sends p in DATA frames. With wait set it waits, before each
// piece, for the stream to have sent all but maxUnsentOutput of what it was
// given, so that what a handler writing faster than its client reads leaves
// waiting in the stream stays bounded; without it, which is a handler on the
// goroutine the connection's datagrams arrive on, everything waits in the
// stream until flow control lets it go.
func (rs *requestStream) WriteBody(p []byte, wait bool) error {
	for len(p) > 0 {
		// A stream a reset or WriteTimeout closed takes nothing more, even
		// in the moment before the QUIC stream itself is reset.
		rs.mu.Lock()
		closed := rs.closed
		rs.mu.Unlock()
		if closed {
			return rs.closedErr()
		}
		if wait {
			if err := rs.s.WaitSendable(maxUnsentOutput); err != nil {
				return rs.closedErr()
			}
		}
		n := min(len(p), maxDataChunk)
		out := bufferpool.Get(n + 16)[:0]
		out = appendFrameHeader(out, frameData, n)
		out = append(out, p[:n]...)
		if err := rs.s.WriteOwned(out, false); err != nil {
			return rs.closedErr()
		}
		p = p[n:]
	}
	return nil
}

// WriteBodyNoWait sends p as WriteBody does without wait, and reports
// whether more than maxUnsentOutput of what the stream was given is now
// unsent.
func (rs *requestStream) WriteBodyNoWait(p []byte) (bool, error) {
	if err := rs.WriteBody(p, false); err != nil {
		return false, err
	}
	return rs.s.Unsent() > maxUnsentOutput, nil
}

// NotifyWritable runs fn once no more than half of maxUnsentOutput is
// unsent, or with the stream's error once it closes. The callback holds a
// reference to rs until it has run: it runs on another goroutine, after the
// stream has closed, perhaps, and the Context has ended, and rs would be
// recycled under it otherwise. A callback that another replaces never runs,
// and leaves rs to the collector rather than to the pool.
func (rs *requestStream) NotifyWritable(fn func(error)) bool {
	rs.refs.Add(1)
	if rs.s.NotifySendable(maxUnsentOutput/2, func(err error) {
		if err != nil {
			err = rs.closedErr()
		}
		fn(err)
		rs.unref()
	}) {
		return true
	}
	rs.unref()
	return false
}

// EndResponse ends a response that streams with the stream's FIN, behind the
// trailers if there are any to send, or resets the stream when the body fell
// short of its content-length, since ending it would leave the client a body
// it cannot tell from a whole one.
func (rs *requestStream) EndResponse(trailer stdhttp.Header, complete bool) error {
	var err error
	rs.mu.Lock()
	if rs.closed || !rs.streaming {
		err := rs.closedErrLocked()
		rs.mu.Unlock()
		return err
	}
	rs.streaming = false
	remoteDone := rs.remoteDone
	if max, limited := rs.fieldLimit(); complete && limited && trailerSize(trailer) > max {
		// The client would refuse the trailers, and a response without them
		// would pass for whole: the stream is reset instead.
		complete = false
		err = errFieldSectionTooLarge
	}
	if !complete {
		rs.closed = true
	}
	stopped := rs.stopWriteTimerLocked()
	rs.mu.Unlock()
	if stopped {
		rs.unref()
	}
	if complete {
		var out []byte
		if len(trailer) > 0 {
			// The stream takes out over, as WriteFinal has it, if the
			// trailer has anything a trailer may carry.
			if out = appendTrailer(rs.encoder(), rs.s.ID(), bufferpool.Get(256)[:0], trailer); len(out) == 0 {
				bufferpool.Put(out)
				out = nil
			}
		}
		err = rs.s.WriteFinal(out, false)
	} else {
		rs.s.Reset(uint64(ErrCodeInternalError))
	}
	if !remoteDone {
		// Answered before the request finished arriving: the rest of it is
		// not wanted, as WriteResponse has it.
		rs.s.StopSending(uint64(ErrCodeNoError))
		rs.failBody(fibhttp.ErrBodyAbandoned)
	}
	if rs.req != nil {
		rs.sc.untrack(rs)
	}
	switch {
	case err == errFieldSectionTooLarge:
		return err
	case err != nil:
		return errStreamClosed
	}
	return nil
}

// declaredLength is the Content-Length header holds, or -1.
func declaredLength(header stdhttp.Header) int64 {
	if values := header["Content-Length"]; len(values) == 1 {
		if n, err := strconv.ParseInt(values[0], 10, 64); err == nil && n >= 0 {
			return n
		}
	}
	return -1
}

// encoder is the connection's QPACK encoder, or nil when its dynamic table
// is off.
func (rs *requestStream) encoder() *qpack.Encoder { return rs.sc.peer.qpackEncoder() }

// fieldLimit is the client's limit on a field section; see
// peerStreams.fieldLimit.
func (rs *requestStream) fieldLimit() (uint64, bool) {
	if rs.sc == nil {
		return 0, false
	}
	return rs.sc.peer.fieldLimit()
}
