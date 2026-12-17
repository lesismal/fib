package core

import (
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/lesismal/fib/taskpool"
)

// A connection is a taskpool.ShardKeyer whose key is its descriptor (the
// socket handle on Windows, which has no fd).
var _ taskpool.ShardKeyer = (*Connection)(nil)

func TestConnectionShardKeyIsDescriptor(t *testing.T) {
	opened := make(chan struct{})
	var key, base uint32
	var fd int
	engine, err := New(DefaultConfig(), Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{
		Open: func(c *Connection) {
			key, base, fd = c.ShardKey(), c.connShardKey(), c.FD()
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
	if key != base {
		t.Errorf("ShardKey() = %d, want the connection's platform key %d", key, base)
	}
	if runtime.GOOS != "windows" && key != uint32(fd) {
		t.Errorf("ShardKey() = %d, want the descriptor %d", key, fd)
	}
	_ = conn.Close()
	engine.Stop()
	<-done
}
