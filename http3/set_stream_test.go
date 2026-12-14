//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http3

import (
	stdhttp "net/http"
	"testing"
)

// TestSetStreamRequestBodyAtHeader checks that the setter installs the hook
// and returns the config it changed, and that nil clears it.
func TestSetStreamRequestBodyAtHeader(t *testing.T) {
	config := DefaultConfig()
	picked := func(*stdhttp.Request) bool { return true }
	if got := config.SetStreamRequestBodyAtHeader(picked); got != &config {
		t.Fatal("SetStreamRequestBodyAtHeader did not return the config")
	}
	if config.StreamRequestBodyAtHeader == nil || !config.StreamRequestBodyAtHeader(nil) {
		t.Fatal("SetStreamRequestBodyAtHeader did not install the hook")
	}
	config.SetStreamRequestBodyAtHeader(nil)
	if config.StreamRequestBodyAtHeader != nil {
		t.Fatal("SetStreamRequestBodyAtHeader(nil) did not clear the hook")
	}
}
