package kcp

import (
	"bytes"
	"fmt"
	"io"
	"testing"
	"time"
)

// TestSendBatchRuns checks the partition a flush is sent in: the runs cover
// every datagram once, in order, and never more than max of them.
func TestSendBatchRuns(t *testing.T) {
	runs := func(n, max int) [][2]int {
		var got [][2]int
		datagramRuns(n, max, func(from, to int) { got = append(got, [2]int{from, to}) })
		return got
	}
	for _, tc := range []struct {
		n, max int
		want   [][2]int
	}{
		{0, 8, nil},
		{3, 0, [][2]int{{0, 3}}},
		{3, 3, [][2]int{{0, 3}}},
		{3, 4, [][2]int{{0, 3}}},
		{10, 3, [][2]int{{0, 3}, {3, 6}, {6, 9}, {9, 10}}},
		{7, 1, [][2]int{{0, 1}, {1, 2}, {2, 3}, {3, 4}, {4, 5}, {5, 6}, {6, 7}}},
	} {
		got := runs(tc.n, tc.max)
		if len(got) != len(tc.want) {
			t.Fatalf("datagramRuns(%d, %d) = %v, want %v", tc.n, tc.max, got, tc.want)
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Fatalf("datagramRuns(%d, %d) = %v, want %v", tc.n, tc.max, got, tc.want)
			}
		}
	}
	// Every datagram exactly once, whatever the cap.
	for _, max := range []int{0, 1, 2, 5, 9, 100} {
		var seen []int
		datagramRuns(9, max, func(from, to int) {
			for i := from; i < to; i++ {
				seen = append(seen, i)
			}
		})
		if len(seen) != 9 {
			t.Fatalf("cap %d covered %d of 9", max, len(seen))
		}
		for i, v := range seen {
			if v != i {
				t.Fatalf("cap %d covered %v", max, seen)
			}
		}
	}
}

// TestSendBatchDefault checks what Config.SendBatch resolves to: the
// default when zero, no limit when negative, and the value itself otherwise.
func TestSendBatchDefault(t *testing.T) {
	for _, tc := range []struct{ set, want int }{
		{0, DefaultSendBatch},
		{-1, 0},
		{-8, 0},
		{1, 1},
		{8, 8},
		{64, 64},
	} {
		if got := (&Config{SendBatch: tc.set}).sendBatch(); got != tc.want {
			t.Fatalf("SendBatch %d resolves to %d, want %d", tc.set, got, tc.want)
		}
	}
}

// TestSendBatch has a session send a message of more datagrams than its
// SendBatch, so that the flush goes as several runs, and checks that the
// peer gets all of it whole, for the default, no limit, and a batch of one,
// three and seven datagrams.
func TestSendBatch(t *testing.T) {
	data := make([]byte, 20<<10) // fifteen datagrams at the default MTU
	for i := range data {
		data[i] = byte(i*7 + i>>9)
	}
	for _, batch := range []int{0, -1, 1, 3, 7} {
		t.Run(fmt.Sprintf("batch%d", batch), func(t *testing.T) {
			cfg := fast3
			cfg.SendBatch = batch
			e := startEngine(t)
			srv := echoServer(t, e, ServerConfig{Config: cfg})
			c, err := Dial(e, srv.Addr().String(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			_ = c.SetReadDeadline(time.Now().Add(20 * time.Second))
			_ = c.SetWriteDeadline(time.Now().Add(20 * time.Second))
			if _, err := c.Write(data); err != nil {
				t.Fatalf("write: %v", err)
			}
			got := make([]byte, len(data))
			if _, err := io.ReadFull(c, got); err != nil {
				t.Fatalf("read: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Fatal("echo differs")
			}
			if st := c.Stats(); st.Sent == 0 || st.Retransmitted != 0 {
				t.Fatalf("stats %+v", st)
			}
		})
	}
}
