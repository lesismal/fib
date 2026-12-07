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

// TestAcceptExhaustedErrors checks which accept failures have the loop try
// the listener again after a wait: those for want of descriptors or memory,
// and not a drained backlog or a listener that is gone.
func TestAcceptExhaustedErrors(t *testing.T) {
	for _, err := range []error{syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM} {
		if !acceptExhausted(err) {
			t.Errorf("%v is not retried later", err)
		}
	}
	for _, err := range []error{nil, syscall.EAGAIN, syscall.EBADF, syscall.EINVAL, syscall.ECONNABORTED} {
		if acceptExhausted(err) {
			t.Errorf("%v is retried later", err)
		}
	}
}
