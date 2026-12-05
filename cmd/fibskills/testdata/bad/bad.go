// Package bad holds what fibskills check reports, each line marked with the
// rules it should report there, and what it must not report, unmarked.
package bad

import (
	"bufio"
	"encoding/json"
	"io"
	stdhttp "net/http"
	"sync"
	"time"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/taskpool"
)

var (
	pool  *taskpool.TaskPool
	kept  []byte
	queue = make(chan []byte, 1)
)

func blocking(c *fibhttp.Context) {
	time.Sleep(time.Second)   // want sleep
	<-time.After(time.Second) // want sleep
	var wg sync.WaitGroup
	wg.Wait() // want wait
	ch := make(chan int)
	<-ch    // want chan
	ch <- 1 // want chan
	select {
	case v := <-ch: // want chan
		_ = v
	}
	select {
	case v := <-ch:
		_ = v
	default:
	}
	_, _ = stdhttp.Get("http://example.com") // want nethttp
	_ = &stdhttp.Client{}                    // want nethttp
	_, _ = io.ReadAll(c.Request.Body)        // want readall
	_ = json.NewDecoder(c.Request.Body)      // want readall
	_ = bufio.NewReader(c.Request.Body)      // want readall
	pool.Go(func() {})                       // want poolgo
	_ = c.Body()                             // want body
	go func() {
		time.Sleep(time.Second) // off the worker: not reported
		<-ch
	}()
	pool.TryGo(func() {
		wg.Wait() // on a pool of its own: not reported
	})
	time.Sleep(0) //fibcheck:ignore a deliberate one
}

func held(c *fibhttp.Context) {
	c.Retain() // want retain
	_ = c.String(200, "ok")
}

func released(c *fibhttp.Context) {
	c.Retain()
	defer c.Release()
}

func bodyChecked(c *fibhttp.Context) {
	if c.RequestBody() == nil {
		_ = c.Body()
	}
}

func keeps(c *fibhttp.Context) {
	c.OnBody(func(data []byte, fin bool, err error) {
		kept = data // want keepdata
		kept = append(kept, data...)
		queue <- data // want chan keepdata
		local := data
		_ = local
	})
}

type conn struct{}

func (conn) OnData(c *fib.Connection, data []byte) {
	kept = data // want keepdata
}

// notAHandler takes no fib type: nothing in it is reported.
func notAHandler() {
	time.Sleep(time.Second)
}
