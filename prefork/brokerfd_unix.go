//go:build unix

package prefork

import (
	"strconv"
	"syscall"

	"github.com/lesismal/fib/internal/preforkenv"
	"github.com/lesismal/fib/internal/reuseportbpf"
)

// takeBrokerFD marks a child's end of the socket pair to its master's
// reuseport broker close-on-exec, once the child has it. The child inherits
// it, as it does every exec.Cmd.ExtraFiles, without the flag, and would
// otherwise pass it on to every program it starts in turn, which could then
// ask the master's broker for selectors as if it were a child. The child
// itself goes on using the descriptor, which the flag leaves open. Only a
// descriptor that is a Unix socket, as the master's is, is touched, so a
// process that merely inherited the variables, with a file or another kind
// of socket at that number, keeps it as it was.
func takeBrokerFD() {
	if preforkenv.Get(childEnv) == "" {
		return
	}
	fd, err := strconv.Atoi(preforkenv.Get(reuseportbpf.BrokerEnv))
	if err != nil || fd < 0 {
		return
	}
	if sa, err := syscall.Getsockname(fd); err != nil {
		return
	} else if _, ok := sa.(*syscall.SockaddrUnix); !ok {
		return
	}
	syscall.CloseOnExec(fd)
}
