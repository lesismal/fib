//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package grpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/lesismal/fib/grpc/codes"
	"github.com/lesismal/fib/grpc/status"
	fibhttp "github.com/lesismal/fib/http"
)

// A message a server-streaming call served through package http sends once
// its client has reset the stream fails, and ends the call.
func TestServeHTTPSendAfterTheClientWent(t *testing.T) {
	impl := &echoImpl{block: make(chan struct{})}
	_, c := dial(t, startHTTP(t, impl, fibhttp.DefaultConfig()))
	ctx, cancel := context.WithCancel(testCtx(t))
	stream, err := c.Count(ctx, &Req{Msg: "block", N: 3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("Recv after cancel = %v", err)
	}
	// The reset reaches the server; then the handler sends again.
	time.Sleep(100 * time.Millisecond)
	close(impl.block)
	time.Sleep(100 * time.Millisecond)
}

// The longest timeout a Duration holds goes out in hours, not wrapped
// around to a negative count of a smaller unit.
func TestEncodeTimeoutOfTheLongestDuration(t *testing.T) {
	for _, d := range []time.Duration{math.MaxInt64, math.MaxInt64 - 1, math.MaxInt64 / 1000 * 1000} {
		got := encodeTimeout(d)
		if strings.HasPrefix(got, "-") || len(got) > 9 {
			t.Fatalf("encodeTimeout(%d) = %q", d, got)
		}
		back, ok := decodeTimeout(got)
		if !ok || back < d-time.Hour {
			t.Fatalf("encodeTimeout(%d) = %q, which decodes to %v, %v", d, got, back, ok)
		}
	}
}

// A streamed request body that ends right after a message's length prefix
// is a truncated message.
func TestHTTPStreamBodyEndsAfterThePrefix(t *testing.T) {
	hs := &httpStream{server: NewServer(), in: newBodyPipe(), ctx: context.Background()}
	go hs.in.write([]byte{0, 0, 0, 0, 3}, true, nil)
	if _, _, err := hs.readMsg(); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("readMsg = %v", err)
	}
}

// waitConnWindowUpdate reads frames until a connection WINDOW_UPDATE of n.
func (c *wireConn) waitConnWindowUpdate(n uint32) {
	c.t.Helper()
	for {
		f := c.expect(frameWindowUpdate, 0)
		if got := binary.BigEndian.Uint32(f.payload); got == n {
			return
		}
	}
}

// DATA on a stream that has ended, and the padding of DATA on one still
// open, are given back to the connection window as they arrive: once a
// quarter of the window has, in one WINDOW_UPDATE.
func TestWireServerCreditsDroppedData(t *testing.T) {
	hold := newHoldService()
	_, addr := startServer(t, &echoImpl{}, UnknownServiceHandler(hold.handle))
	c := dialWire(t, addr, true)
	c.write(headersFrame(1, c.request("/hold/1"), false))
	hold.waitEntered(t, "/hold/1")
	// A call with no request ends at once.
	c.write(headersFrame(3, c.request("/test.Echo/Unary"), true))
	c.trailers(3)
	c.sync()

	chunk := make([]byte, defaultMaxFrame)
	const quarter = connWindow / 4
	var frames [][]byte
	for range quarter / defaultMaxFrame {
		frames = append(frames, dataFrame(3, chunk, false))
	}
	c.write(frames...)
	c.waitConnWindowUpdate(quarter)

	// One byte short of a quarter on the ended stream, then padded DATA on
	// the open one: its padding is what crosses it.
	frames = frames[:0]
	for range quarter/defaultMaxFrame - 1 {
		frames = append(frames, dataFrame(3, chunk, false))
	}
	frames = append(frames, dataFrame(3, chunk[:defaultMaxFrame-1], false))
	c.write(frames...)
	c.write(rawFrame(frameData, flagPadded, 1, []byte{4, 'a', 0, 0, 0, 0}))
	c.waitConnWindowUpdate(quarter - 1 + 5)
}

// floodServer writes frames to c on a goroutine of its own, and reads until
// the server ends the connection with a GOAWAY, whose code it returns.
func floodServer(t *testing.T, c *wireConn, frames []byte) errCode {
	t.Helper()
	written := make(chan error, 1)
	go func() {
		_, err := c.conn.Write(frames)
		written <- err
	}()
	code := c.goAway()
	select {
	case <-written:
	case <-time.After(15 * time.Second):
		t.Fatal("the flood was not written")
	}
	return code
}

// Empty HEADERS that do not end their header block are counted as frames
// that ask for nothing, and too many end the connection. Empty DATA on a
// held call, which costs the server least, spends most of the budget first,
// so that the HEADERS are what runs it out however slowly the server goes;
// the streams they open are refused, past a limit the held call takes.
func TestWireServerEmptyHeadersFlood(t *testing.T) {
	hold := newHoldService()
	_, addr := startServer(t, &echoImpl{}, MaxConcurrentStreams(1), UnknownServiceHandler(hold.handle))
	c := dialWire(t, addr, true)
	c.write(headersFrame(1, c.request("/hold/1"), false))
	hold.waitEntered(t, "/hold/1")
	var flood bytes.Buffer
	for range controlFrameBurst - 20 {
		flood.Write(dataFrame(1, nil, false))
	}
	for i := range 500 {
		id := uint32(2*i + 3)
		flood.Write(rawFrame(frameHeaders, flagEndStream, id, nil))
		flood.Write(rawFrame(frameContinuation, flagEndHeaders, id, c.request("/test.Echo/Unary")))
	}
	if code := floodServer(t, c, flood.Bytes()); code != errEnhanceCalm {
		t.Fatalf("GOAWAY %d", code)
	}
}

// Stream errors the client makes are counted as resets, and too many end
// the connection. The budget refills streamResetRate a second, so one past
// the burst was not enough for a server the race detector slowed (CI
// 47315931073): three bursts would take it over 20 seconds to outlast.
func TestWireServerStreamErrorFlood(t *testing.T) {
	_, addr := startServer(t, &echoImpl{})
	c := dialWire(t, addr, true)
	var flood bytes.Buffer
	for range 3 * streamResetBurst {
		flood.Write(rawFrame(frameWindowUpdate, 0, 1, u32(0)))
	}
	if code := floodServer(t, c, flood.Bytes()); code != errEnhanceCalm {
		t.Fatalf("GOAWAY %d", code)
	}
}

// A header list over the limit on a stream id a client may not open is a
// connection error, not a refused stream.
func TestWireServerOversizedHeadersOnABadID(t *testing.T) {
	_, addr := startServer(t, &echoImpl{})
	c := dialWire(t, addr, true)
	c.write(oversizedHeaderList(2))
	if code := c.goAway(); code != errProtocol {
		t.Fatalf("GOAWAY %d", code)
	}
}

// A client's message that waits for the stream's window ends with the
// call's context.
func TestClientSendWaitsForWindowUntilCanceled(t *testing.T) {
	hold := newHoldService()
	_, addr := startServer(t, &echoImpl{}, UnknownServiceHandler(hold.handle))
	cc, _ := dial(t, addr)
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	cs, err := cc.NewStream(ctx, &StreamDesc{ClientStreams: true, ServerStreams: true}, "/hold/window")
	if err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() { sent <- cs.SendMsg(&Req{Msg: strings.Repeat("x", 2*streamWindow)}) }()
	select {
	case err := <-sent:
		t.Fatalf("a message past the window was sent: %v, %v", err, cs.RecvMsg(&Rsp{}))
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-sent:
		// The send ends either with the context's error or, once the
		// cancellation has ended the stream, with io.EOF, the call's status
		// then coming from RecvMsg.
		if err == io.EOF {
			err = cs.RecvMsg(&Rsp{})
		}
		if status.Code(err) != codes.Canceled {
			t.Fatalf("SendMsg = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("SendMsg did not return")
	}
}
