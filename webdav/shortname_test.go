//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"errors"
	"os"
	"testing"
)

// TestIsShortName checks the shape of an 8.3 short name, whatever the
// platform.
func TestIsShortName(t *testing.T) {
	for name, want := range map[string]bool{
		"FIB-WE~1": true, "fib-we~1": true, "GIT~1": true, "PROPST~1.TXT": true, "AB12~123": true,
		"x~1": true, "FIB-WE~1.": true, "FIB-WE~1 . ": true, "FIB-WE~1::$DATA": true, "~1": true,
		"FIB-WE~": false, "a~b": false, "file.txt~1": false, "LONGNAME~1": false,
		"README~1.MARKDOWN": false, "notes~": false, ".fib-webdav-x": false, "x": false,
	} {
		if got := isShortName(name); got != want {
			t.Errorf("isShortName(%q) = %v", name, got)
		}
	}
}

// TestDirRefusesShortNames checks that a Dir on a platform with 8.3 short
// names refuses a name with one, which could reach a temporary or hidden
// file by its second name, and takes it as any other name elsewhere.
func TestDirRefusesShortNames(t *testing.T) {
	d, err := NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	saved := shortNames
	defer func() { shortNames = saved }()
	for _, on := range []bool{false, true} {
		shortNames = on
		for _, name := range []string{"/FIB-WE~1", "/a/GIT~1/b", "/PROPST~1.TXT"} {
			_, err := d.OpenFile(ctx, name, os.O_RDONLY, 0)
			if refused := errors.Is(err, errInvalidName); refused != on {
				t.Errorf("short names %v: %s: %v", on, name, err)
			}
		}
		if _, err := d.Stat(ctx, "/plain.txt"); errors.Is(err, errInvalidName) {
			t.Errorf("short names %v: a plain name refused", on)
		}
	}
}
