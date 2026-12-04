//go:build linux

package webdav

import "testing"

// TestCreationTimeMissing checks that a Dir resource gone since it was
// listed has no creation time.
func TestCreationTimeMissing(t *testing.T) {
	d, err := NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, ok := (&dirInfo{d: d, rel: "missing"}).CreationTime(); ok {
		t.Fatal("creation time of a missing file")
	}
}
