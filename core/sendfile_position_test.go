//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import (
	"bytes"
	"io"
	"os"
	"testing"
	"time"
)

// TestSendFileIgnoresTheCallersPosition checks that a file SendFile queues
// goes from the offset it was given, whatever the caller does with its own
// file afterwards: http's ReadFrom seeks past what it handed over, and closes
// the file, before a corked connection writes it. On Windows the file once
// shared its position with the caller's handle, and TransmitFile, posted only
// at the Flush, read from the end and sent nothing.
func TestSendFileIgnoresTheCallersPosition(t *testing.T) {
	const size = 32 << 10
	path, data := writeTestFile(t, size)
	for _, closeIt := range []bool{false, true} {
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		c, client := connectOne(t, HandlerFuncs{})
		c.Cork()
		if err := c.Send([]byte("head")); err != nil {
			t.Fatal(err)
		}
		if err := c.SendFile(f, 100, size-200); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Seek(0, io.SeekEnd); err != nil {
			t.Fatal(err)
		}
		if closeIt {
			_ = f.Close()
		}
		if err := c.Send([]byte("tail")); err != nil {
			t.Fatal(err)
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
		got := make([]byte, size-200+8)
		if _, err := io.ReadFull(client, got); err != nil {
			t.Fatalf("close=%v: %v", closeIt, err)
		}
		want := append(append([]byte("head"), data[100:size-100]...), "tail"...)
		if !bytes.Equal(got, want) {
			t.Fatalf("close=%v: the peer read other bytes than were sent", closeIt)
		}
		if !closeIt {
			_ = f.Close()
		}
	}
}
