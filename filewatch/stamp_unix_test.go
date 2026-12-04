//go:build unix

package filewatch

import (
	"io/fs"
	"testing"
	"time"
)

// fakeInfo is a FileInfo whose Sys is not a Stat_t.
type fakeInfo struct{}

func (fakeInfo) Name() string       { return "fake" }
func (fakeInfo) Size() int64        { return 0 }
func (fakeInfo) Mode() fs.FileMode  { return 0 }
func (fakeInfo) ModTime() time.Time { return time.Time{} }
func (fakeInfo) IsDir() bool        { return false }
func (fakeInfo) Sys() any           { return nil }

// A FileInfo that carries no Stat_t leaves the stamp's system fields zero.
func TestSysStampWithoutStat(t *testing.T) {
	var s Stamp
	sysStamp(&s, fakeInfo{})
	if s.Inode != 0 || s.Device != 0 {
		t.Fatalf("stamp %+v", s)
	}
}
