// Command server is a fib TCP echo server for the FIB_WORKER_POLL experiment.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/core"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9100", "listen address")
	flag.Parse()
	h := core.HandlerFuncs{Data: func(c *core.Connection, b []byte) { _ = c.Send(b) }}
	engine, err := fib.New(fib.DefaultConfig(), fib.Binding{Network: "tcp", Addr: *addr, Handler: h})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	go func() { _ = engine.Run() }()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	fmt.Printf("worker_poll_rounds=%d\n", core.WorkerPollRounds())
	engine.Close()
}
