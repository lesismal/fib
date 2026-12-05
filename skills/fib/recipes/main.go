// Command recipes is a fib HTTP server whose handlers are the patterns the fib
// skill teaches, each one non-blocking and with its request body streamed:
//
//	POST /upload        hash a body of any size as it arrives (OnBody)
//	PUT  /files/{name}  store a body in a file as it arrives (SaveBody)
//	POST /json          a small JSON body, read whole with a hard limit
//	ANY  /proxy/...     a streaming reverse proxy, both directions paced
//	GET  /fanout        three upstream calls, the last one back answers
//	GET  /slow          blocking work on a pool of its own, 503 when full
//	GET  /events        server-sent events from a hub, no goroutine per client
//
// Copy the handler you need. Run: go run . -addr 127.0.0.1:8080 -upstream http://127.0.0.1:9090
// Its tests (main_test.go) run every route against a real engine, and
// fibskills check reports nothing for this file.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	stdhttp "net/http"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/taskpool"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	upstream := flag.String("upstream", "http://127.0.0.1:9090", "upstream for /proxy and /fanout")
	dir := flag.String("dir", ".", "directory /files stores uploads in")
	flag.Parse()
	s, err := newServer(*addr, *upstream, *dir)
	if err != nil {
		panic(err)
	}
	defer s.close()
	if err := s.engine.Run(); err != nil {
		panic(err)
	}
}

// server holds what the handlers share: the async client, the pool for
// blocking work and the event hub.
type server struct {
	engine   *fib.Engine
	client   *fibhttp.Client
	jobs     *taskpool.TaskPool
	hub      *hub
	upstream string
	dir      string
}

// eventInterval is how often /events sends one.
var eventInterval = time.Second

func newServer(addr, upstream, dir string) (*server, error) {
	s := &server{upstream: upstream, dir: dir, hub: newHub(eventInterval)}

	config := fibhttp.DefaultConfig()
	// DefaultConfig streams already; set here so that the reader sees it.
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 4 << 10 // bodies up to 4 KiB arrive whole
	config.MaxStreamedBodyBytes = 1 << 30       // the largest streamed body
	config.ReadBodyTimeout = time.Hour          // a large upload outlives the 5 minute default

	engine, err := fib.New(fib.DefaultConfig(), fib.Binding{
		Addr:    addr,
		Handler: fibhttp.NewHandlerWithConfig(config, fibhttp.HandlerFunc(s.route)),
	})
	if err != nil {
		return nil, err
	}
	s.engine = engine

	clientConfig := fibhttp.DefaultClientConfig()
	clientConfig.StreamResponseBody = true // large upstream bodies stream through, never buffered
	clientConfig.StreamResponseBodyThreshold = 4 << 10
	s.client = fibhttp.NewClient(engine, clientConfig)

	// Blocking work never runs on the engine's workers: it gets a bounded
	// pool of its own.
	s.jobs = taskpool.NewAdaptive(taskpool.AdaptiveConfig{
		Name: "jobs", MinWorkers: 2, MaxWorkers: 64, QueueSize: 1024,
	})
	return s, nil
}

func (s *server) close() {
	s.hub.stop()
	s.client.Close()
	s.engine.Close()
	s.jobs.Stop()
}

func (s *server) route(c *fibhttp.Context) {
	path := c.Request.URL.Path
	switch {
	case path == "/upload":
		s.upload(c)
	case len(path) > len("/files/") && path[:len("/files/")] == "/files/":
		s.save(c)
	case path == "/json":
		s.json(c)
	case len(path) >= len("/proxy/") && path[:len("/proxy/")] == "/proxy/":
		s.proxy(c)
	case path == "/fanout":
		s.fanout(c)
	case path == "/slow":
		s.slow(c)
	case path == "/events":
		s.events(c)
	default:
		_ = c.String(stdhttp.StatusNotFound, "not found\n")
	}
}

// upload hashes a body of any size as it arrives. The handler returns at
// once; the body comes to the callback piece by piece, paced by TCP.
func (s *server) upload(c *fibhttp.Context) {
	if err := c.LimitBody(1 << 30); err != nil {
		return // answered 413 before the client sent the body
	}
	h := sha256.New()
	var n int64
	c.OnBody(func(data []byte, fin bool, err error) {
		if err != nil {
			return // the client left, or the body broke: nothing to answer
		}
		h.Write(data) // data is only valid during this call
		n += int64(len(data))
		if fin {
			_ = c.String(stdhttp.StatusOK, "%d %x\n", n, h.Sum(nil))
		}
	})
}

// save stores the body in a file as it arrives and answers with what it
// stored.
func (s *server) save(c *fibhttp.Context) {
	if err := c.LimitBody(1 << 30); err != nil {
		return
	}
	name := filepath.Base(c.Request.URL.Path)
	c.SaveBody(filepath.Join(s.dir, name), nil) // nil: answer with RespondSaved
}

// json reads a small JSON body whole, whichever way it arrived.
func (s *server) json(c *fibhttp.Context) {
	readAll(c, 1<<20, func(body []byte, err error) {
		if err != nil {
			return // too large or broken: answered 413 or closed
		}
		var v any
		if err := json.Unmarshal(body, &v); err != nil {
			_ = c.String(stdhttp.StatusBadRequest, "%v\n", err)
			return
		}
		_ = c.JSON(stdhttp.StatusOK, v)
	})
}

// readAll gives done the whole body, at most limit bytes of it: at once for a
// body that arrived whole, and once the last piece is in for a streamed one.
// A body over limit is answered with 413 and done is not called for it, or
// called with the error when its length was not declared.
func readAll(c *fibhttp.Context, limit int64, done func([]byte, error)) {
	if c.RequestBody() == nil { // arrived whole: c.Body() holds it
		done(c.Body(), nil)
		return
	}
	if err := c.LimitBody(limit); err != nil {
		return
	}
	var buf []byte
	c.OnBody(func(data []byte, fin bool, err error) {
		if err != nil {
			done(nil, err)
			return
		}
		buf = append(buf, data...) // a copy: data is reused after the call
		if fin {
			done(buf, nil)
		}
	})
}

// proxy passes a request to the upstream and its response back, both bodies
// streamed and paced: a slow upstream holds the client's upload, a slow
// client holds the upstream's response. Nothing waits and no body is held
// whole.
func (s *server) proxy(c *fibhttp.Context) {
	ctx, cancel := context.WithCancel(context.Background())
	out, err := stdhttp.NewRequestWithContext(ctx, c.Request.Method,
		s.upstream+c.Request.URL.RequestURI()[len("/proxy"):], nil)
	if err != nil {
		cancel()
		_ = c.String(stdhttp.StatusBadRequest, "%v\n", err)
		return
	}
	for k, v := range c.Request.Header {
		out.Header[k] = append([]string(nil), v...) // the request's header is recycled after
	}
	removeHopHeaders(out.Header)

	var once sync.Once
	done := func() { once.Do(func() { cancel(); c.Release() }) }
	c.Retain()
	c.OnCancel(func(error) { done() }) // the client left: give up the upstream request too

	var body *fibhttp.BodyWriter
	if c.Request.ContentLength != 0 {
		body = fibhttp.NewBodyWriter(256 << 10)
		out.Body, out.ContentLength = body, c.Request.ContentLength
	}

	s.client.Do(out, func(resp *fibhttp.ClientResponse, err error) {
		if err != nil {
			_ = c.String(stdhttp.StatusBadGateway, "%v\n", err)
			done()
			return
		}
		for k, v := range resp.Header {
			c.Header()[k] = v
		}
		removeHopHeaders(c.Header())
		c.Header().Del("Content-Length")
		c.WriteHeader(resp.StatusCode)
		resp.OnBody(func(data []byte, fin bool, err error) {
			if err != nil {
				done() // the client sees the response end short
				return
			}
			above, werr := c.WriteNoWait(data) // queued, never waits
			if werr != nil {
				resp.Close()
				done()
				return
			}
			if fin {
				_ = c.FlushError()
				done()
				return
			}
			if above { // the client is slow: stop reading the upstream until it catches up
				resp.HoldBody(true)
				if !c.OnWritable(func(error) { resp.HoldBody(false) }) {
					resp.HoldBody(false)
				}
			}
		})
	})

	if body == nil {
		return
	}
	c.OnBody(func(data []byte, fin bool, err error) {
		switch {
		case err != nil:
			body.CloseWithError(err)
			return
		case len(data) > 0:
			if _, werr := body.Write(data); werr != nil { // copies, never waits
				return // the upstream request is over
			}
		}
		if fin {
			_ = body.Close()
			return
		}
		c.HoldBody(true) // the upstream is slow: stop reading the client until it catches up
		if !body.OnDrain(func() { c.HoldBody(false) }) {
			c.HoldBody(false)
		}
	})
}

func removeHopHeaders(h stdhttp.Header) {
	for _, k := range []string{"Connection", "Keep-Alive", "Proxy-Connection", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		h.Del(k)
	}
}

// fanout asks the upstream for three items at once and answers with all of
// them: one hold per call, and the last call back writes the response.
func (s *server) fanout(c *fibhttp.Context) {
	const n = 3
	var (
		mu      sync.Mutex
		parts   [n][]byte
		pending atomic.Int32
	)
	pending.Store(n)
	for i := 0; i < n; i++ {
		req, _ := stdhttp.NewRequest(stdhttp.MethodGet, s.upstream+"/item?i="+strconv.Itoa(i), nil)
		c.Retain()
		s.client.Do(req, func(resp *fibhttp.ClientResponse, err error) {
			defer c.Release() // after the last one has written
			var part []byte
			if err == nil && resp.StatusCode == stdhttp.StatusOK {
				part, _ = resp.BodyBytes() // stays valid past the callback; nil when it streams
			}
			mu.Lock()
			parts[i] = part
			mu.Unlock()
			if pending.Add(-1) != 0 {
				return
			}
			var b bytes.Buffer
			b.WriteByte('[')
			for j, p := range parts {
				if j > 0 {
					b.WriteByte(',')
				}
				if p == nil {
					p = []byte("null")
				}
				b.Write(bytes.TrimSpace(p))
			}
			b.WriteByte(']')
			_ = c.Respond(stdhttp.StatusOK, "application/json", b.Bytes())
		})
	}
}

// slow runs work that can only block (a blocking library, a disk scan) on
// the jobs pool, and sheds load rather than wait when the pool is full.
func (s *server) slow(c *fibhttp.Context) {
	id := c.Query("id") // copied out before the request goes to another goroutine
	c.Retain()
	if !s.jobs.TryGo(func() {
		defer c.Release()
		_ = c.String(stdhttp.StatusOK, "%s\n", blockingLookup(id))
	}) {
		_ = c.String(stdhttp.StatusServiceUnavailable, "busy\n")
		c.Release()
	}
}

// blockingLookup stands for a call that can only block. It runs on the jobs
// pool, never on a worker.
func blockingLookup(id string) string {
	time.Sleep(10 * time.Millisecond)
	return "item " + id
}

// events streams server-sent events. The handler subscribes and returns; the
// hub writes to every subscriber from one goroutine.
func (s *server) events(c *fibhttp.Context) {
	_ = c.SetWriteDeadline(time.Time{}) // the stream outlives Config.WriteTimeout
	c.Header().Set("Content-Type", "text/event-stream")
	c.Header().Set("Cache-Control", "no-cache")
	c.Retain() //fibcheck:ignore the hub releases it, when the client leaves or falls behind
	s.hub.subscribe(c)
}

// hub sends an event to its subscribers every interval. Its lock is held
// while it writes, and a subscriber is removed under it before its request
// is released, so nothing writes to a Context after its Release: a released
// Context is recycled for another request.
type hub struct {
	mu   sync.Mutex
	subs map[*fibhttp.Context]*sync.Once
	quit chan struct{}
	seq  int
}

func newHub(interval time.Duration) *hub {
	h := &hub{subs: map[*fibhttp.Context]*sync.Once{}, quit: make(chan struct{})}
	go h.run(interval)
	return h
}

func (h *hub) subscribe(c *fibhttp.Context) {
	once := new(sync.Once)
	h.mu.Lock()
	h.subs[c] = once
	h.mu.Unlock()
	c.OnCancel(func(error) { h.drop(c) })
}

// drop removes c and gives up its hold, once whoever calls it.
func (h *hub) drop(c *fibhttp.Context) {
	h.mu.Lock()
	once := h.subs[c]
	delete(h.subs, c)
	h.mu.Unlock()
	if once != nil {
		once.Do(c.Release)
	}
}

func (h *hub) run(interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-h.quit:
			return
		case <-t.C:
			h.publish()
		}
	}
}

func (h *hub) publish() {
	h.mu.Lock()
	h.seq++
	event := []byte(fmt.Sprintf("data: %d\n\n", h.seq))
	var gone []*fibhttp.Context
	var onces []*sync.Once
	for c, once := range h.subs {
		above, err := c.WriteNoWait(event)
		if err == nil {
			err = c.FlushError()
		}
		if err != nil || above { // gone, or too far behind: drop it
			delete(h.subs, c)
			gone, onces = append(gone, c), append(onces, once)
		}
	}
	h.mu.Unlock()
	for i, c := range gone {
		onces[i].Do(c.Release)
	}
}

func (h *hub) stop() {
	close(h.quit)
	h.mu.Lock()
	subs := h.subs
	h.subs = map[*fibhttp.Context]*sync.Once{}
	h.mu.Unlock()
	for c, once := range subs {
		once.Do(c.Release)
	}
}
