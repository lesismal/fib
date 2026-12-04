package bittorrent

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/metainfo"
)

// copyTree copies the files of src below dst, but those dst has.
func copyTree(t *testing.T, dst, src string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		to := filepath.Join(dst, rel)
		if _, err := os.Stat(to); err == nil {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
			return err
		}
		return os.WriteFile(to, b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestRecheckFindsData rechecks torrents whose data appeared after their
// first check: v1 pieces pass, v2 ones wait for their layer, and the
// empty file is written.
func TestRecheckFindsData(t *testing.T) {
	sdir := t.TempDir()
	testFiles(t, sdir, "content", 40_000, 0)
	for _, v := range []metainfo.Version{metainfo.V1, metainfo.V2} {
		mi := buildTorrent(t, sdir, "content", v, 16<<10)
		if v == metainfo.V2 {
			mi.PieceLayers = nil
		}
		ldir := t.TempDir()
		var evs allEvents
		c := newTestClient(t, ldir, evs.option)
		tor, err := c.AddTorrent(mi, nil)
		if err != nil {
			t.Fatal(err)
		}
		evs.waitChecked(t, tor, 1)
		copyTree(t, ldir, sdir)
		if err := tor.Recheck(); err != nil {
			t.Fatal(err)
		}
		evs.waitChecked(t, tor, 2)
		locked(tor, func() {
			if v == metainfo.V1 && tor.missing != 0 {
				t.Errorf("v1: %d missing", tor.missing)
			}
			if v == metainfo.V2 && len(tor.partials) == 0 {
				t.Error("v2: no pieces waiting for their layer")
			}
		})
	}
}

// TestRecheckInterrupted stops, removes and pauses torrents during their
// rechecks.
func TestRecheckInterrupted(t *testing.T) {
	_, mi := wireTorrent(t, 3)
	var evs allEvents
	var failOpen atomic.Bool
	mem := NewMemoryStorage()
	c := newTestClient(t, t.TempDir(), evs.option, func(c *Config) {
		c.DiskWorkers = 1
		c.Storage = func(info *metainfo.Info) (Storage, error) {
			if failOpen.Load() {
				return nil, errors.New("no storage")
			}
			return mem(info)
		}
	})
	tor, err := c.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	evs.waitChecked(t, tor, 1)
	// Stopped: the storage is gone under the check.
	unblock := blockDisk(c)
	if err := tor.Recheck(); err != nil {
		t.Fatal(err)
	}
	tor.Stop()
	unblock()
	if e := evs.waitChecked(t, tor, 2); !errors.Is(e.Err, ErrRecheckInterrupted) {
		t.Fatalf("recheck stopped: %v", e.Err)
	}
	// A stopped torrent whose storage cannot be opened.
	failOpen.Store(true)
	if err := tor.Recheck(); err == nil {
		t.Fatal("recheck without storage: no error")
	}
	failOpen.Store(false)

	// Asked again, and paused meanwhile: checked again, paused.
	tor.Start()
	waitTorrentState(t, tor, StateDownloading)
	unblock = blockDisk(c)
	if err := tor.Recheck(); err != nil {
		t.Fatal(err)
	}
	if err := tor.Recheck(); err != nil {
		t.Fatal(err)
	}
	tor.Pause()
	unblock()
	evs.waitChecked(t, tor, 4)
	if s := tor.State(); s != StatePaused {
		t.Fatalf("state %v", s)
	}

	// Removed: a piece downloaded since the recheck began is not checked
	// again, and the check ends with the torrent.
	tor.Start()
	waitTorrentState(t, tor, StateDownloading)
	unblock = blockDisk(c)
	if err := tor.Recheck(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "check of piece 0 queued", func() bool {
		c.disk.mu.Lock()
		defer c.disk.mu.Unlock()
		return len(c.disk.jobs) > 0
	})
	locked(tor, func() { tor.pieces[0].have = true })
	if err := tor.Remove(false); err != nil {
		t.Fatal(err)
	}
	unblock()
	time.Sleep(50 * time.Millisecond)
	locked(tor, func() {
		if err := tor.startRecheckLocked(); err != nil {
			t.Error(err)
		}
	})
	if err := tor.Recheck(); err == nil {
		t.Fatal("recheck of a removed torrent: no error")
	}
}

// TestRecheckDuringFirstCheck asks for a recheck while the first check
// runs, and removes the torrent before that check ends.
func TestRecheckDuringFirstCheck(t *testing.T) {
	sdir, mi := wireTorrent(t, 2)
	gate := make(chan struct{})
	var opened sync.Once
	open := func() { opened.Do(func() { close(gate) }) }
	defer open()
	files := NewFileStorage(sdir, FileStorageOptions{})
	c := newTestClient(t, sdir, func(c *Config) {
		c.Storage = func(info *metainfo.Info) (Storage, error) {
			st, err := files(info)
			return gatedStorage{st, gate}, err
		}
	})
	tor, err := c.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tor.Recheck(); err != nil {
		t.Fatal(err)
	}
	if _, err := tor.ResumeData(); err == nil {
		t.Fatal("resume data during the check: no error")
	}
	// Remove waits out the storage's reads, and the check may be in one the
	// gate holds already, as it was on a slow CI runner, which then waited
	// for the gate as the gate waited for Remove: the gate opens once Remove
	// has begun.
	opener := time.AfterFunc(50*time.Millisecond, open)
	defer opener.Stop()
	removed := make(chan error, 1)
	go func() { removed <- tor.Remove(false) }()
	select {
	case err := <-removed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Remove did not return")
	}
}

// TestTrustedPieces drives the check of pieces AddOptions.Seed trusts.
func TestTrustedPieces(t *testing.T) {
	sdir, mi := wireTorrent(t, 3)
	c := newTestClient(t, sdir)
	tor, err := c.AddTorrent(mi, &AddOptions{Seed: true})
	if err != nil {
		t.Fatal(err)
	}
	waitTorrentState(t, tor, StateSeeding)
	// A check under way is waited for.
	ch := make(chan struct{})
	locked(tor, func() { tor.trustChecks[0] = ch })
	res := make(chan bool, 1)
	go func() { res <- tor.checkTrusted(0) }()
	time.Sleep(50 * time.Millisecond)
	locked(tor, func() {
		delete(tor.trustChecks, 0)
		close(ch)
	})
	select {
	case ok := <-res:
		if !ok {
			t.Fatal("piece 0 failed")
		}
	case <-time.After(wireTimeout):
		t.Fatal("check not done")
	}
	// Checked now: had.
	if !tor.checkTrusted(0) {
		t.Fatal("piece 0 not had")
	}
	locked(tor, func() { tor.markTrustedLocked(0) }) // had already
	// Stopped: not checked.
	tor.Stop()
	if tor.checkTrusted(1) {
		t.Fatal("trusted piece served without storage")
	}

	// A piece under way taken as had.
	_, mi2 := wireTorrent(t, 4)
	lt, err := c.AddTorrent(mi2, &AddOptions{Paused: true})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "checked", func() bool {
		lt.mu.Lock()
		defer lt.mu.Unlock()
		return !lt.checking
	})
	locked(lt, func() {
		p := newPartial(1, lt.pieces[1].dataLen)
		lt.pieces[1].partial = p
		lt.partials[1] = p
		lt.markTrustedLocked(1)
		if lt.partials[1] != nil {
			t.Error("partial kept")
		}
	})

	// A v2 piece without its layer cannot be checked yet.
	vdir, _, bare, _ := v2Torrent(t)
	vc := newTestClient(t, vdir)
	vt, err := vc.AddTorrent(bare, &AddOptions{Seed: true})
	if err != nil {
		t.Fatal(err)
	}
	waitTorrentState(t, vt, StateSeeding)
	if vt.checkTrusted(0) {
		t.Fatal("v2 piece without its layer passed")
	}
}
