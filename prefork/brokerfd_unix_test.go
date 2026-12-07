//go:build unix

package prefork

import (
	"strconv"
	"syscall"
	"testing"

	"github.com/lesismal/fib/internal/reuseportbpf"
)

// fdFlags returns fd's descriptor flags.
func fdFlags(t *testing.T, fd int) uintptr {
	t.Helper()
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFD, 0)
	if errno != 0 {
		t.Fatal(errno)
	}
	return flags
}

// A child marks the broker's socket it inherited close-on-exec, so that a
// program it starts does not inherit it too; a descriptor of another kind at
// that number, or one in a process that is no child, is left alone.
func TestTakeBrokerFDSetsCloseOnExec(t *testing.T) {
	// Linux's pair is SOCK_SEQPACKET, which not every system has for Unix
	// sockets; the flag is the same on a stream pair.
	pair, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(pair[0])
	defer syscall.Close(pair[1])
	var pipe [2]int
	if err := syscall.Pipe(pipe[:]); err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(pipe[0])
	defer syscall.Close(pipe[1])

	t.Setenv(reuseportbpf.BrokerEnv, strconv.Itoa(pair[1]))
	t.Setenv(childEnv, "")
	takeBrokerFD()
	if fdFlags(t, pair[1])&syscall.FD_CLOEXEC != 0 {
		t.Fatal("a process that is no child marked the descriptor")
	}

	t.Setenv(childEnv, "1")
	t.Setenv(reuseportbpf.BrokerEnv, strconv.Itoa(pipe[1]))
	takeBrokerFD()
	if fdFlags(t, pipe[1])&syscall.FD_CLOEXEC != 0 {
		t.Fatal("a pipe at the broker's number was marked")
	}

	t.Setenv(reuseportbpf.BrokerEnv, strconv.Itoa(pair[1]))
	takeBrokerFD()
	if fdFlags(t, pair[1])&syscall.FD_CLOEXEC == 0 {
		t.Fatal("the broker's descriptor is not close-on-exec in the child")
	}
}
