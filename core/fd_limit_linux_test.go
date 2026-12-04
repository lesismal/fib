//go:build linux

package core

import (
	"os"
	"strconv"
	"syscall"
	"testing"
)

// exhaustDescriptors has the process open no more descriptors: it fills
// every free number below the highest one open, and lowers the soft limit
// to just past that. The returned function frees one, so that exactly one
// more can be opened; Cleanup puts the limit back and closes the fillers.
func exhaustDescriptors(t *testing.T) (freeOne func()) {
	t.Helper()
	var old syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &old); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("no /proc/self/fd: %v", err)
	}
	highest := 0
	for _, e := range entries {
		if fd, err := strconv.Atoi(e.Name()); err == nil && fd > highest {
			highest = fd
		}
	}
	var fillers []int
	t.Cleanup(func() {
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &old); err != nil {
			t.Error(err)
		}
		for _, fd := range fillers {
			syscall.Close(fd)
		}
	})
	last := -1
	for last < highest {
		fd, err := syscall.Open("/dev/null", syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		fillers = append(fillers, fd)
		last = fd
	}
	limit := old
	limit.Cur = uint64(last + 1)
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Skipf("cannot lower the descriptor limit: %v", err)
	}
	if fd, err := syscall.Open("/dev/null", syscall.O_RDONLY|syscall.O_CLOEXEC, 0); err == nil {
		syscall.Close(fd)
		t.Skip("a descriptor could still be opened")
	}
	return func() {
		n := len(fillers) - 1
		syscall.Close(fillers[n])
		fillers = fillers[:n]
	}
}

// What opens a descriptor fails cleanly, closing what it opened before,
// when the process may open no more: a backend, a loop's relay, an engine
// and its pollers, a splice's pipe and a connection's File.
func TestOutOfDescriptors(t *testing.T) {
	server := newOfflineServer(t)
	c, _ := offlineSocketConnection(t, server)
	ready := &Engine{}
	if err := ready.openBackend(); err != nil {
		t.Fatal(err)
	}
	defer ready.closeBackend()
	single := DefaultConfig()
	single.SplitEventLoops = false
	pollers := DefaultConfig()
	pollers.SplitEventLoops, pollers.EventLoopCount = true, 2
	var pool splicePool

	freeOne := exhaustDescriptors(t)

	if err := (&Engine{}).openBackend(); err != syscall.EMFILE {
		t.Errorf("openBackend: %v, want EMFILE", err)
	}
	if w := newEpollWaiter(ready.epollFD); w != nil {
		w.close()
		t.Error("a waiter was made with no descriptor for its relay")
	}
	if e, err := New(single); err == nil {
		e.Close()
		t.Error("New with a loop of its own succeeded")
	}
	if e, err := New(pollers); err == nil {
		e.Close()
		t.Error("New with pollers succeeded")
	}
	if _, err := pool.get(); err != syscall.EMFILE {
		t.Errorf("a splice pipe: %v, want EMFILE", err)
	}
	if pool.open != 0 {
		t.Errorf("%d pipes counted open", pool.open)
	}
	if f, err := c.File(); err == nil {
		f.Close()
		t.Error("File succeeded")
	}

	// Room for the instance, and none for its wake-up descriptor.
	freeOne()
	if err := (&Engine{}).openBackend(); err != syscall.EMFILE {
		t.Errorf("openBackend with room for one: %v, want EMFILE", err)
	}
}
