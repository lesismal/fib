//go:build linux

package filewatch

import (
	"os"
	"path/filepath"
	"testing"
)

// A symbolic link on the way to the root whose directory cannot be watched,
// one the process may search but not read, fails New.
func TestNewWithALinkInAnUnreadableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every directory")
	}
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	locked := filepath.Join(dir, "locked")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(locked, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0o311); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	w, err := New(filepath.Join(locked, "link"), func(Event) {})
	if err == nil {
		_ = w.Close()
		t.Fatal("New watched a link in a directory it cannot read")
	}
}

// Dropping a directory whose watch descriptor has no node left removes the
// directory alone.
func TestDropDirectoryWithoutANode(t *testing.T) {
	r := newRecorder(t, t.TempDir())
	w := r.w
	w.mu.Lock()
	w.dirs["gone"] = -1
	w.dropLocked("gone")
	_, left := w.dirs["gone"]
	w.mu.Unlock()
	if left {
		t.Fatal("the directory is still listed")
	}
}

// control reports the descriptor's errors: one closed, and a file that is
// not there.
func TestControlErrors(t *testing.T) {
	w, err := New(t.TempDir(), func(Event) {})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.control(func(int) error { return nil }); err == nil {
		t.Fatal("control of a closed descriptor succeeded")
	}
	file := w.file
	w.file = nil
	defer func() { w.file = file }()
	if err := w.control(func(int) error { return nil }); err == nil {
		t.Fatal("control without a file succeeded")
	}
}
