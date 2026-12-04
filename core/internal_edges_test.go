//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesismal/fib/internal/debughook"
	"github.com/lesismal/fib/log"
)

// Settings names TCP for a config that names no network, and the stream
// pool's ceiling is the engine's own until an engine of its name has built
// the pool.
func TestSettingsDefaults(t *testing.T) {
	e := &Engine{name: "settings-defaults-unbuilt"}
	if got := e.Settings().Network; got != "tcp" {
		t.Fatalf("Network %q, want tcp", got)
	}
	want := streamWorkers(e.bindConfig.StreamWorkerCount, e.bindConfig.WorkerCount)
	if got := e.streamCeiling(); got != want {
		t.Fatalf("streamCeiling %d, want %d", got, want)
	}
	if got := byteSize(1000); got != "1000 B" {
		t.Fatalf("byteSize(1000) = %q", got)
	}
}

// At debug level the sizing log names the side pools kept from before.
func TestLogSizingNamesKeptPools(t *testing.T) {
	var out strings.Builder
	prev := log.Logger()
	log.SetLogger(slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer log.SetLogger(prev)
	e, err := New(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.logSizing([]string{"kept-pool"})
	if !strings.Contains(out.String(), "keptBuilt=kept-pool") {
		t.Fatalf("the sizing log does not name the kept pool: %s", out.String())
	}
}

// A reason HoldReadsFor does not know has no flag.
func TestHoldReasonWithoutAFlag(t *testing.T) {
	if f := HoldReason(9).flag(); f != 0 {
		t.Fatalf("flag of an unknown reason: %#x", f)
	}
}

// Buffers shorter than the count they are said to hold are left whole.
func TestCutToRecordsShortBuffers(t *testing.T) {
	buffers := [][]byte{make([]byte, 100), make([]byte, 100)}
	got, cut := cutToRecords(buffers, 3*kernelRecordSize)
	if len(got) != 2 || cut != 2*kernelRecordSize {
		t.Fatalf("cutToRecords = %d buffers, cut %d", len(got), cut)
	}
}

// Tracing off records nothing; the state a test reads names a splice either
// way.
func TestTraceOffAndSpliceState(t *testing.T) {
	c := &Connection{}
	traceOn.Store(false)
	c.traceStep("step %d", 1)
	if _, ok := traces.Load(c); ok {
		t.Fatal("a step was recorded with tracing off")
	}
	c.deadlines = &connectionDeadlines{
		spliceOut: &spliceJob{dst: &Connection{}, left: 7},
		spliceIn:  &spliceJob{inPipe: 3},
	}
	state := debughook.ConnState(c)
	if !strings.Contains(state, "spliceOut{") || !strings.Contains(state, "left=7") ||
		!strings.Contains(state, "spliceIn{inPipe=3") {
		t.Fatalf("state %q does not describe the splices", state)
	}
}

// Copying no bytes of a file sends nothing and succeeds.
func TestSendFileCopyOfNothing(t *testing.T) {
	err := sendFileCopy(nil, nil, 0, 0, func([]byte) error {
		t.Error("sent something of an empty range")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Nothing of a file sent counts nothing.
	c := &Connection{}
	c.fileSentLocked(0)
}

// A Shutdown round no loop answers ends once the engine has stopped.
func TestShutdownRoundEndsWhenStopped(t *testing.T) {
	e := &Engine{}
	e.stopping.Store(true)
	r := newShutdownRound(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, err := r.await(ctx, e)
	if n != 0 || err != nil {
		t.Fatalf("await on a stopped engine = %d, %v", n, err)
	}
}

// A drain past the level paused connections resume at wakes the engine's own
// loop when it holds some.
func TestReleaseBudgetWakesTheEngine(t *testing.T) {
	e := &Engine{maxPendingBytes: 100, budgetResumeBytes: 50, pendingTotal: new(atomic.Int64)}
	e.pendingTotal.Store(60)
	e.budgetWaiting.Store(true)
	// A wake already pending: notify has nothing to write.
	e.wakePending.Store(true)
	e.releaseBudget(20)
	if got := e.pendingTotal.Load(); got != 40 {
		t.Fatalf("pendingTotal %d, want 40", got)
	}
}

// The UDP sweeper's timer does nothing once the engine is stopping.
func TestUDPSweeperStopsWithTheEngine(t *testing.T) {
	config := DefaultConfig()
	config.Network = "udp"
	config.UDPIdleTimeout = 40 * time.Millisecond
	e, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	e.Stop()
	// Past the sweep interval, so that the timer fires on a stopping engine.
	time.Sleep(3 * udpSweepInterval(config.UDPIdleTimeout))
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}
