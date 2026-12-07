//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package core

import (
	"syscall"
	"testing"
)

// TestAcceptRetryable checks which accept failures the accept loop goes on
// past: one connection's abort does not stop the listener's backlog, while
// running out of descriptors, or a listener that is gone, does.
func TestAcceptRetryable(t *testing.T) {
	if !acceptRetryable(syscall.ECONNABORTED) {
		t.Error("ECONNABORTED stops the accept loop")
	}
	for _, err := range []error{nil, syscall.EAGAIN, syscall.EMFILE, syscall.ENFILE, syscall.EBADF, syscall.EINVAL} {
		if acceptRetryable(err) {
			t.Errorf("%v is retried", err)
		}
	}
}
