//go:build !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd && !windows

package core

// startSplice does nothing on the portable backend, which has no splice.
func (r *Relay) startSplice() {}
