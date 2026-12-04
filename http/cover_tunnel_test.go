//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"bufio"
	"io"
	"net"
	stdhttp "net/http"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
)

// cvTunPacer is a TunnelWriter that paces its tunnel, recording the holds it
// is asked for.
type cvTunPacer struct{ holds []bool }

func (p *cvTunPacer) SendParts(_, _ []byte) error { return nil }
func (p *cvTunPacer) SendOwned([]byte) error      { return nil }
func (p *cvTunPacer) CloseAfterSend()             {}
func (p *cvTunPacer) Close() error                { return nil }
func (p *cvTunPacer) HoldReads(hold bool)         { p.holds = append(p.holds, hold) }
func (p *cvTunPacer) Unsent() int                 { return 0 }
func (p *cvTunPacer) WaitSendable(int) error      { return nil }

// A tunnel whose writer paces it takes a hold for each reason a byte has a
// bit for, and passes over the rest; a tunnel whose writer can neither queue
// nor notify has no queue to look at and cannot say when its output drains.
func TestCoverTunnelWithoutConnection(t *testing.T) {
	pacer := &cvTunPacer{}
	tunnel := &Tunnel{w: pacer}
	tunnel.HoldReadsFor(fib.HoldReason(8), true)
	tunnel.HoldReadsFor(fib.HoldApp, true)
	tunnel.HoldReadsFor(fib.HoldApp, false)
	if len(pacer.holds) != 2 || !pacer.holds[0] || pacer.holds[1] {
		t.Fatalf("holds %v", pacer.holds)
	}
	if tunnel.QueueConnection() != nil {
		t.Fatal("a tunnel without a connection has a queue")
	}
	if tunnel.NotifyOutput(1, func(error) {}) {
		t.Fatal("a writer that cannot notify was said to")
	}
}

// cvTunQueue is a tunnel handler that reports, as its tunnel opens, whether
// the tunnel's queue is its connection's and whether an empty queue has
// anything to wait for.
type cvTunQueue struct{ got chan [2]bool }

func (h *cvTunQueue) OnTunnelOpen(t *Tunnel) {
	h.got <- [2]bool{t.QueueConnection() != nil, t.NotifyOutput(1<<20, func(error) {})}
	t.CloseAfterSend()
}
func (h *cvTunQueue) OnTunnelData(*Tunnel, []byte) {}
func (h *cvTunQueue) OnTunnelClose(*Tunnel, error) {}

// Over HTTP/1.1 the tunnel's queue is its connection's, and output below the
// limit has nothing to wait for.
func TestCoverTunnelQueueOverHTTP1(t *testing.T) {
	h := &cvTunQueue{got: make(chan [2]bool, 1)}
	addr := serve(t, NewHandler(HandlerFunc(func(c *Context) {
		if _, err := c.Upgrade("q", nil, h); err != nil {
			_ = c.Respond(stdhttp.StatusUpgradeRequired, "text/plain", nil)
		}
	})))
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: q\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := stdhttp.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil || resp.StatusCode != stdhttp.StatusSwitchingProtocols {
		t.Fatalf("response %v, %v", resp, err)
	}
	select {
	case got := <-h.got:
		if !got[0] || got[1] {
			t.Fatalf("queue connection %v, waiting %v", got[0], got[1])
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the tunnel did not open")
	}
}
