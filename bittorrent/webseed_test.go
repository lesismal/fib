package bittorrent

import (
	"bytes"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/metainfo"
)

func TestWebSeed(t *testing.T) {
	for _, c := range []struct {
		name    string
		version metainfo.Version
		sizes   []int
		single  bool
	}{
		{"multi-hybrid", metainfo.Hybrid, []int{300_000, 5, 120_000}, false},
		{"single-v1-file-url", metainfo.V1, []int{250_000}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			sdir, ldir := t.TempDir(), t.TempDir()
			name := "content"
			files := testFiles(t, sdir, name, c.sizes...)
			var ranges atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Range") != "" {
					ranges.Add(1)
				}
				http.FileServer(http.Dir(sdir)).ServeHTTP(w, r)
			}))
			defer srv.Close()
			b := metainfo.Builder{Version: c.version, PieceLength: 16 << 10, WebSeeds: []string{srv.URL + "/"}}
			if c.single {
				b.WebSeeds = []string{srv.URL + "/" + name}
			}
			mi, err := b.BuildPath(filepath.Join(sdir, name))
			if err != nil {
				t.Fatal(err)
			}
			leecher := newTestClient(t, ldir)
			lt, err := leecher.AddTorrent(mi, nil)
			if err != nil {
				t.Fatal(err)
			}
			waitDone(t, lt)
			checkFiles(t, ldir, files)
			if ranges.Load() == 0 {
				t.Fatal("no range requests")
			}
		})
	}
}

// A piece had and checked while a web seed's request for it ran, from
// peers, is not written over by what the seed then sends.
func TestWebSeedDoesNotOverwriteAHadPiece(t *testing.T) {
	sdir, ldir := t.TempDir(), t.TempDir()
	name := "content"
	files := testFiles(t, sdir, name, 16<<10)
	var lt *Torrent
	var served atomic.Bool
	ready := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-ready:
		case <-time.After(transferTimeout):
		}
		// The piece arrives from peers meanwhile, and passes its check.
		lt.mu.Lock()
		st, info := lt.storage, lt.info
		lt.mu.Unlock()
		if err := writeData(st, info, 0, files[name]); err != nil {
			t.Error(err)
		}
		lt.mu.Lock()
		lt.markHaveLocked(0)
		lt.mu.Unlock()
		served.Store(true)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte{0xAA}, 16<<10))
	}))
	defer srv.Close()
	b := metainfo.Builder{Version: metainfo.V1, PieceLength: 16 << 10, WebSeeds: []string{srv.URL + "/" + name}}
	mi, err := b.BuildPath(filepath.Join(sdir, name))
	if err != nil {
		t.Fatal(err)
	}
	leecher := newTestClient(t, ldir)
	lt, err = leecher.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	close(ready)
	waitFor(t, "the web seed's fetch", func() bool {
		lt.mu.Lock()
		defer lt.mu.Unlock()
		return served.Load() && len(lt.seeds) == 1 && lt.seeds[0].inFlight == 0
	})
	checkFiles(t, ldir, files)
}

// URLFilter judges the address a web seed's name resolves to before the
// client connects: refused, the seed gets no request and its fetches fail;
// granted, the piece comes from it, dialed by that address.
func TestWebSeedURLFilter(t *testing.T) {
	sdir := t.TempDir()
	name := "content"
	files := testFiles(t, sdir, name, 40_000)
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.FileServer(http.Dir(sdir)).ServeHTTP(w, r)
	}))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	b := metainfo.Builder{Version: metainfo.V1, PieceLength: 16 << 10, WebSeeds: []string{"http://localhost:" + port + "/" + name}}
	mi, err := b.BuildPath(filepath.Join(sdir, name))
	if err != nil {
		t.Fatal(err)
	}

	refused := newTestClient(t, t.TempDir(), func(c *Config) {
		c.URLFilter = func(a netip.AddrPort) bool { return !a.Addr().IsLoopback() }
	})
	rt, err := refused.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a refused web seed fetch", func() bool {
		rt.mu.Lock()
		defer rt.mu.Unlock()
		return len(rt.seeds) == 1 && rt.seeds[0].fails > 0
	})
	rt.mu.Lock()
	err = rt.seeds[0].err
	rt.mu.Unlock()
	if !errors.Is(err, errURLFiltered) {
		t.Fatalf("the refused web seed failed with %v", err)
	}
	if n := requests.Load(); n != 0 {
		t.Fatalf("a refused web seed got %d requests", n)
	}

	var mu sync.Mutex
	var asked []netip.AddrPort
	ldir := t.TempDir()
	granted := newTestClient(t, ldir, func(c *Config) {
		c.URLFilter = func(a netip.AddrPort) bool {
			mu.Lock()
			asked = append(asked, a)
			mu.Unlock()
			return true
		}
	})
	gt, err := granted.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitDone(t, gt)
	checkFiles(t, ldir, files)
	mu.Lock()
	defer mu.Unlock()
	if len(asked) == 0 || !asked[0].Addr().IsLoopback() || strconv.Itoa(int(asked[0].Port())) != port {
		t.Fatalf("URLFilter asked about %v", asked)
	}
}
