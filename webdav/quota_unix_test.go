//go:build linux || darwin || dragonfly || freebsd || openbsd

package webdav

import (
	"os"
	"path/filepath"
	"testing"
)

// TestDiskSpaceFailures checks diskSpace of a file that is not open.
func TestDiskSpaceFailures(t *testing.T) {
	if _, _, err := diskSpace(nil, ""); err == nil {
		t.Error("diskSpace of no file")
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, _, err := diskSpace(f, ""); err == nil {
		t.Error("diskSpace of a closed file")
	}
}
