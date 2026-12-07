//go:build linux

package core

import (
	"syscall"
	"testing"
)

// TestAcceptRetryableLinux checks the accept failures Linux passes on from
// one pending connection, which the accept loop goes on past: the network
// errors accept(2) lists, and EPERM, a connection firewall rules refused.
func TestAcceptRetryableLinux(t *testing.T) {
	for _, err := range []error{syscall.EPERM, syscall.EPROTO, syscall.ENETDOWN, syscall.EHOSTUNREACH} {
		if !acceptRetryable(err) {
			t.Errorf("%v stops the accept loop", err)
		}
	}
}
