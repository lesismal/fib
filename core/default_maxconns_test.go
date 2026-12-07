package core

import "testing"

// DefaultConfig caps accepted connections at four fifths of the descriptor
// limit, sets none where the limit is unknown or unbounded, and leaves the
// write watermark where it was without the cap.
func TestDefaultMaxConns(t *testing.T) {
	for _, tc := range []struct {
		fds, want int
	}{
		{0, 0},
		{-1, 0},
		{1, 1},
		{256, 204},
		{1024, 819},
		{1 << 20, 838860},
		{maxDefaultConnsFDs - 1, (maxDefaultConnsFDs - 1) * 4 / 5},
		{maxDefaultConnsFDs, 0},
		{int(^uint(0) >> 1), 0},
	} {
		if got := (Machine{FDs: tc.fds}).DefaultMaxConns(); got != tc.want {
			t.Errorf("FDs %d: DefaultMaxConns() = %d, want %d", tc.fds, got, tc.want)
		}
	}

	if got, want := DefaultConfig().MaxConns, DefaultMaxConns(); got != want {
		t.Errorf("DefaultConfig().MaxConns = %d, want %d", got, want)
	}
	if got, want := DefaultMaxConns(), DetectMachine().DefaultMaxConns(); got != want {
		t.Errorf("DefaultMaxConns() = %d, the machine's is %d", got, want)
	}

	// The default cap is not a deployment's own count: the watermark sized
	// with it is the one sized with none, on machines whose descriptors
	// allow more connections than the reference count and fewer.
	for _, m := range []Machine{
		{CPUs: 8, Memory: 32 << 30, FDs: 1 << 20},
		{CPUs: 8, Memory: 32 << 30, FDs: 4096},
		{CPUs: 2, Memory: 1 << 30, FDs: 65536},
	} {
		for _, readBuffer := range []int{16 << 10, 64 << 10} {
			with := m.Sizing(readBuffer, 0, m.DefaultMaxConns())
			without := m.Sizing(readBuffer, 0, 0)
			if with != without {
				t.Errorf("%+v, read buffer %d: sizing with the default cap %+v, without %+v", m, readBuffer, with, without)
			}
		}
		// A cap of the deployment's own still takes the watermark down.
		big := m.Sizing(64<<10, 0, 4_000_000)
		if def := m.Sizing(64<<10, 0, 0); m.FDs >= 1<<20 && big.WriteWatermark > def.WriteWatermark {
			t.Errorf("%+v: an explicit cap of 4M conns raised the watermark %d past %d", m, big.WriteWatermark, def.WriteWatermark)
		}
	}
}

// A Config with DefaultConfig's cap logs it as the default, and another
// value as set.
func TestDefaultMaxConnsIsNotCustom(t *testing.T) {
	c := DefaultConfig()
	if customConfig(c)["maxConns"] {
		t.Error("DefaultConfig's MaxConns logged as set")
	}
	c.MaxConns = DefaultMaxConns() + 1
	if !customConfig(c)["maxConns"] {
		t.Error("a MaxConns other than the default logged as the default")
	}
}
