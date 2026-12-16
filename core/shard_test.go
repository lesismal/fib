package core

import (
	"net"
	"testing"
	"time"

	"github.com/lesismal/fib/taskpool"
)

// A connection is a taskpool.ShardKeyer whose key is its descriptor.
var _ taskpool.ShardKeyer = (*Connection)(nil)

func TestConnectionShardKeyIsDescriptor(t *testing.T) {
	opened := make(chan struct{})
	var key uint32
	var fd int
	engine, err := New(DefaultConfig(), Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{
		Open: func(c *Connection) {
			key, fd = c.ShardKey(), c.FD()
			close(opened)
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := engine.LocalAddr()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	conn, err := net.DialTimeout("tcp", addr.String(), time.Second)
	if err != nil {
		engine.Stop()
		<-done
		t.Fatal(err)
	}
	select {
	case <-opened:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for OnOpen")
	}
	if key != uint32(fd) {
		t.Errorf("ShardKey() = %d, want the descriptor %d", key, fd)
	}
	_ = conn.Close()
	engine.Stop()
	<-done
}
