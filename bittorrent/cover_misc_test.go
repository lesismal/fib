package bittorrent

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bittorrent/peer"
)

// failWrites is a memory storage whose writes fail.
type failWrites struct{ Storage }

func (failWrites) WriteAt(int, []byte, int64) (int, error) { return 0, errors.New("write failed") }

// TestWriteFailures has a peer send blocks the storage cannot write, as
// blocks written one at a time and as a piece buffered whole.
func TestWriteFailures(t *testing.T) {
	sdir, mi := wireTorrent(t, 2)
	ih := [20]byte(mi.Info.InfoHashV1())
	content, err := os.ReadFile(filepath.Join(sdir, "content"))
	if err != nil {
		t.Fatal(err)
	}
	for name, queue := range map[string]int64{"blocks": 1, "buffered": 0} {
		t.Run(name, func(t *testing.T) {
			var evs allEvents
			mem := NewMemoryStorage()
			c := newTestClient(t, t.TempDir(), evs.option, func(c *Config) {
				c.DiskQueueBytes = queue
				c.Storage = func(info *metainfo.Info) (Storage, error) {
					st, err := mem(info)
					return failWrites{st}, err
				}
			})
			tor, err := c.AddTorrent(mi, nil)
			if err != nil {
				t.Fatal(err)
			}
			waitTorrentState(t, tor, StateDownloading)
			r := dialRaw(t, c, ih)
			r.send(&peer.Message{Type: peer.MsgHaveAll}, &peer.Message{Type: peer.MsgUnchoke})
			req := r.expect("request", isType(peer.MsgRequest))
			off := int(req.Index)*16<<10 + int(req.Begin)
			r.send(&peer.Message{Type: peer.MsgPiece, Index: req.Index, Begin: req.Begin, Data: content[off : off+int(req.Length)]})
			waitFor(t, "write error", func() bool { return len(evs.of(tor, EventError)) > 0 })
		})
	}
}

// TestWebSeedFailures fetches from web seeds that answer badly.
func TestWebSeedFailures(t *testing.T) {
	sdir := t.TempDir()
	testFiles(t, sdir, "content", 40_000, 5, 20_000)
	b := metainfo.Builder{Version: metainfo.Hybrid, PieceLength: 16 << 10}
	mi, err := b.BuildPath(filepath.Join(sdir, "content"))
	if err != nil {
		t.Fatal(err)
	}
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0: // the file
			http.FileServer(http.Dir(sdir)).ServeHTTP(w, r)
		case 1: // no ranges, and a body too short to skip into
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("x"))
		case 2: // a range too short
			w.Header().Set("Content-Range", "bytes 0-0/1")
			w.WriteHeader(http.StatusPartialContent)
			w.Write([]byte("x"))
		case 3: // zeros: pieces that fail their check
			w.Header().Set("Content-Range", r.Header.Get("Range"))
			w.WriteHeader(http.StatusPartialContent)
			w.Write(make([]byte, 40_000))
		}
	}))
	defer srv.Close()
	c := newTestClient(t, t.TempDir(), memStorage)
	tor, err := c.AddTorrent(mi, &AddOptions{Paused: true})
	if err != nil {
		t.Fatal(err)
	}
	info := mi.Info
	if u := webSeedURL(srv.URL, info, info.FileList()[0]); !strings.HasPrefix(u, srv.URL+"/content/") {
		t.Fatalf("web seed URL %q", u)
	}
	ctx := context.Background()
	// Across the end of the first file and its padding.
	buf := make([]byte, 16<<10)
	if err := tor.webSeedRead(ctx, srv.URL+"/", info, 32<<10, buf); err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 10)
	if err := tor.webSeedGet(ctx, "://bad", 0, dst); err == nil {
		t.Fatal("bad URL: no error")
	}
	if err := tor.webSeedGet(ctx, "http://127.0.0.1:1/x", 0, dst); err == nil {
		t.Fatal("refused: no error")
	}
	mode.Store(1)
	if err := tor.webSeedGet(ctx, srv.URL+"/x", 5, dst); err == nil {
		t.Fatal("short body: no error")
	}
	mode.Store(2)
	if err := tor.webSeedGet(ctx, srv.URL+"/x", 0, dst); err == nil {
		t.Fatal("short range: no error")
	}
	tor.Remove(false)

	// A web seed of bad data: its pieces fail.
	mode.Store(3)
	mi.URLList = []string{srv.URL + "/"}
	tor, err = c.AddTorrent(mi, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "hash failure", func() bool { return tor.Stats().HashFails > 0 })
	tor.Remove(false)
}

// fakeHolder records the holds of a diskPool.
type fakeHolder struct{ held chan bool }

func (h fakeHolder) HoldReads(hold bool) { h.held <- hold }

func TestDiskPoolClosed(t *testing.T) {
	d := newDiskPool(1, 10)
	block := make(chan struct{})
	d.run(func() { <-block })
	h := fakeHolder{make(chan bool, 4)}
	d.runBytes(100, h, func() {})
	if !<-h.held {
		t.Fatal("not held")
	}
	closed := make(chan struct{})
	go func() { d.close(); close(closed) }()
	select {
	case hold := <-h.held:
		if hold {
			t.Fatal("held again")
		}
	case <-time.After(wireTimeout):
		t.Fatal("not resumed by close")
	}
	close(block)
	<-closed
	// Closed: jobs run on goroutines of their own.
	ran := make(chan struct{}, 2)
	d.run(func() { ran <- struct{}{} })
	d.runBytes(1, nil, func() { ran <- struct{}{} })
	for range 2 {
		select {
		case <-ran:
		case <-time.After(wireTimeout):
			t.Fatal("job not run")
		}
	}
}

func TestTorrentMisc(t *testing.T) {
	sdir := t.TempDir()
	testFiles(t, sdir, "content", 20_000, 5, 20_000)
	b := metainfo.Builder{Version: metainfo.Hybrid, PieceLength: 16 << 10}
	mi, err := b.BuildPath(filepath.Join(sdir, "content"))
	if err != nil {
		t.Fatal(err)
	}
	c := newTestClient(t, sdir)
	tor, err := c.AddTorrent(mi, &AddOptions{FilePriorities: []int{PriorityHigh}})
	if err != nil {
		t.Fatal(err)
	}
	waitDone(t, tor)
	tor.Start() // running already
	if n := len(tor.Files()); n != 3 {
		t.Fatalf("%d files", n)
	}
	if got, ok := c.Torrent([20]byte(mi.Info.InfoHashV1())); !ok || got != tor {
		t.Fatal("not found by its key")
	}
	locked(tor, func() {
		if err := tor.setInfoLocked(mi.Info); err != nil {
			t.Error(err)
		}
		tor.markHaveLocked(0)
		var r rate
		r.tick(0)
		// The limits of the torrent's own.
		tor.lim.MaxConns, tor.lim.UploadSlots, tor.lim.SeedTime = -1, 3, time.Hour
		if tor.maxConnsLocked() < 1<<20 || tor.uploadSlotsLocked() != 3 {
			t.Error("torrent limits")
		}
		if _, d := tor.seedLimitsLocked(); d != time.Hour {
			t.Error("seed time")
		}
		tor.lim = TorrentLimits{}
		// The picker's index.
		tor.indexRemoveLocked(0)
		if i, ok := tor.lowestIndex(&prioClass{n: 300}, PriorityNormal, 0, func(int32) bool { return true }); ok {
			t.Errorf("lowest index %d of a torrent had", i)
		}
	})
	// Nothing wanted: done, progress full.
	for i := range tor.Info().FileList() {
		tor.SetFilePriority(i, PriorityNone)
	}
	if p := tor.Stats().Progress; p != 1 {
		t.Fatalf("progress %v", p)
	}
	// A piece not had back in the index, below the first missing.
	locked(tor, func() {
		ps := &tor.pieces[0]
		ps.have, ps.prio = false, PriorityNormal
		tor.pick.firstMissing = 2
		tor.indexAddLocked(0)
		ps.have = true
		tor.indexRemoveLocked(0)
	})
	// Sources with candidates, some connected.
	tor.AddPeers("10.0.0.1:1", "0.0.0.0:1", "10.0.0.2:0", addrOf(c))
	locked(tor, func() {
		for _, cand := range tor.pool {
			cand.connected = true
		}
	})
	if s := tor.Sources(); s[4].Candidates == 0 || s[4].Connected == 0 {
		t.Fatalf("sources %+v", s)
	}
	// Paused during its check, started again: checking still.
	if err := tor.Recheck(); err != nil {
		t.Fatal(err)
	}
	tor.Pause()
	tor.Start()
	tor.Remove(false)
	// An emit after the client closed.
	var evs allEvents
	ec := newTestClient(t, t.TempDir(), evs.option)
	ec.Close()
	ec.emit(Event{Type: EventError})
	ec.Refilter() // no filter
	// A torrent whose storage cannot be opened.
	fc := newTestClient(t, t.TempDir(), func(c *Config) {
		c.Storage = func(*metainfo.Info) (Storage, error) { return nil, errors.New("no storage") }
	})
	if _, err := fc.AddTorrent(mi, nil); err == nil {
		t.Fatal("no storage: no error")
	}
	// A magnet's torrent has no priorities to work out.
	mt, err := fc.AddMagnet((&metainfo.Magnet{InfoHash: metainfo.InfoHash{7}}).String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	locked(mt, mt.recomputePrioritiesLocked)
}

// TestDialPaths dials peers that fail in different ways.
func TestDialPaths(t *testing.T) {
	_, mi := wireTorrent(t, 2)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	conns := make(chan net.Conn, 16)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				close(conns)
				return
			}
			conns <- c
		}
	}()
	next := func() net.Conn {
		t.Helper()
		select {
		case c := <-conns:
			t.Cleanup(func() { c.Close() })
			return c
		case <-time.After(wireTimeout):
			t.Fatal("no dial")
		}
		return nil
	}
	f := &allowFilter{refuseAll: true}
	f.allow.Store(true)
	var sourced atomic.Bool
	src := peerSourceFunc(func(ctx context.Context, t *Torrent, found func([]netip.AddrPort)) {
		if sourced.CompareAndSwap(false, true) {
			found([]netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:1")})
		}
	})
	c := newTestClient(t, t.TempDir(), memStorage, f.option, func(c *Config) {
		c.Encryption = EncryptionAllow
		c.UTPDialTimeout = 100 * time.Millisecond
		c.DisableTrackers = false
		c.PeerSources = []PeerSource{src}
	})
	tor, err := c.AddTorrent(mi, &AddOptions{Trackers: []string{"http://127.0.0.1:1/announce"}})
	if err != nil {
		t.Fatal(err)
	}
	waitTorrentState(t, tor, StateDownloading)
	// uTP first, unanswered; then TCP, which this side closes before the
	// handshake.
	tor.AddPeers(ln.Addr().String())
	next().Close()
	// A dial in flight when Refilter refuses its address. The candidate is
	// dialed again only once the attempt before has been counted failed,
	// which a slow runner had not done yet when this asked once (CI
	// 47361724518), so it asks until the dial comes.
	tor.AddPeers(ln.Addr().String())
	var hold net.Conn
	for deadline := time.Now().Add(wireTimeout); hold == nil; {
		locked(tor, func() {
			for _, cand := range tor.pool {
				cand.nextTry = time.Time{}
			}
			tor.connectPeersLocked(time.Now())
		})
		select {
		case hold = <-conns:
			t.Cleanup(func() { hold.Close() })
		case <-time.After(50 * time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatal("no dial")
			}
		}
	}
	waitFor(t, "dial recorded", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return len(tor.dials) > 0
	})
	f.allow.Store(false)
	tor.AddPeers("10.0.0.3:3")
	locked(tor, func() {
		tor.pool[netip.MustParseAddrPort("10.0.0.4:4")] = &candidate{addr: netip.MustParseAddrPort("10.0.0.4:4")}
	})
	c.Refilter()
	// Refused: not dialed.
	locked(tor, func() {
		a := netip.MustParseAddrPort("10.0.0.6:6")
		tor.pool[a] = &candidate{addr: a}
		tor.connectPeersLocked(time.Now())
		delete(tor.pool, a)
	})
	hold.SetReadDeadline(time.Now().Add(wireTimeout))
	if _, err := hold.Read(make([]byte, 1<<10)); err == nil {
		for {
			if _, err := hold.Read(make([]byte, 1<<10)); err != nil {
				break
			}
		}
	}
	f.allow.Store(true)
	locked(tor, func() {
		// A candidate that failed six times, found by others than
		// AddPeers, is forgotten.
		a := netip.MustParseAddrPort("10.0.0.5:5")
		cand := &candidate{addr: a, sources: SourcePEX, fails: 5, dialing: true}
		tor.pool[a] = cand
		tor.dialFailedLocked(&dialAttempt{cand: cand}, true, errors.New("x"))
		if tor.pool[a] != nil {
			t.Error("candidate kept")
		}
		tor.dialDoneLocked(&dialAttempt{cand: cand}) // done already
		// Candidates not dialed: connected, a seed while seeding, at
		// the limit of dials.
		tor.pool[a] = &candidate{addr: a, connected: true}
		tor.connectPeersLocked(time.Now())
		delete(tor.pool, a)
		tor.addPeersLocked(SourceManual, false, []netip.AddrPort{{}})
	})
	// A full pool takes no more.
	locked(tor, func() {
		for i := range maxCandidates {
			a := netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 1, byte(i >> 8), byte(i)}), 1)
			tor.pool[a] = &candidate{addr: a, connected: true}
		}
		tor.addPeersLocked(SourcePEX, false, []netip.AddrPort{netip.MustParseAddrPort("10.2.0.1:1")})
	})
	waitFor(t, "peer source asked", sourced.Load)
	locked(tor, func() {
		clear(tor.pool)
		a := netip.MustParseAddrPort("10.0.0.7:7")
		tor.pool[a] = &candidate{addr: a, seed: true}
		// At the limits of connections and of dials half open; a seed
		// while seeding.
		tor.halfOpen += 1000
		tor.connectPeersLocked(time.Now())
		tor.halfOpen -= 1000
		c.halfOpen.Add(1000)
		tor.connectPeersLocked(time.Now())
		c.halfOpen.Add(-1000)
		missing := tor.missing
		tor.missing = 0
		tor.connectPeersLocked(time.Now())
		tor.missing = missing
		delete(tor.pool, a)
	})
	// A dialed peer that turns out to be this client.
	tor.AddPeers(ln.Addr().String())
	locked(tor, func() {
		for _, cand := range tor.pool {
			cand.nextTry = time.Time{}
		}
		tor.connectPeersLocked(time.Now())
	})
	// EncryptionAllow dials again with MSE once a plaintext dial fails, so
	// a retry of an earlier step's dial may come first (CI 47374135044):
	// the dial this step makes opens with a plaintext handshake.
	var (
		self net.Conn
		h    peer.Handshake
	)
	for tries := 0; self == nil; tries++ {
		if tries == 4 {
			t.Fatal("no dial opened with a plaintext handshake")
		}
		c := next()
		c.SetDeadline(time.Now().Add(wireTimeout))
		hs := make([]byte, peer.HandshakeLen)
		if _, err := io.ReadFull(c, hs); err != nil {
			c.Close()
			continue
		}
		if parsed, err := peer.ParseHandshake(hs); err == nil {
			self, h = c, parsed
		} else {
			c.Close()
		}
	}
	h.PeerID = c.peerID
	if _, err := self.Write(peer.AppendHandshake(nil, &h)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, self); err != nil {
		t.Fatalf("not closed: %v", err)
	}
	// A torrent without trackers announces to none.
	_, mi2 := wireTorrent(t, 3)
	if _, err := c.AddTorrent(mi2, nil); err != nil {
		t.Fatal(err)
	}
	// Scrapes of an unreachable tracker: failed, then not due.
	tor.scrapeTracker(context.Background(), "http://127.0.0.1:1/announce", mi.Info.InfoHashV1(), 0)
	tor.scrapeTracker(context.Background(), "http://127.0.0.1:1/announce", mi.Info.InfoHashV1(), 0)
	c.Close()
}

type peerSourceFunc func(ctx context.Context, t *Torrent, found func([]netip.AddrPort))

func (f peerSourceFunc) Find(ctx context.Context, t *Torrent, found func([]netip.AddrPort)) {
	f(ctx, t, found)
}

func TestResumeDataErrors(t *testing.T) {
	_, mi := wireTorrent(t, 2)
	// Files not there.
	c := newTestClient(t, t.TempDir())
	tor, err := c.AddTorrent(mi, &AddOptions{Paused: true})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "checked", func() bool {
		tor.mu.Lock()
		defer tor.mu.Unlock()
		return !tor.checking
	})
	if _, err := tor.ResumeData(); err != nil {
		t.Fatal(err)
	}
	// A stat that fails.
	mem := NewMemoryStorage()
	fc := newTestClient(t, t.TempDir(), func(c *Config) {
		c.Storage = func(info *metainfo.Info) (Storage, error) {
			st, err := mem(info)
			return failStat{st}, err
		}
	})
	ft, err := fc.AddTorrent(mi, &AddOptions{Paused: true})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "checked", func() bool {
		ft.mu.Lock()
		defer ft.mu.Unlock()
		return !ft.checking
	})
	if _, err := ft.ResumeData(); err == nil {
		t.Fatal("failed stat: no error")
	}
	// Stopped, with storage that cannot be opened again.
	var fail atomic.Bool
	oc := newTestClient(t, t.TempDir(), func(c *Config) {
		c.Storage = func(info *metainfo.Info) (Storage, error) {
			if fail.Load() {
				return nil, os.ErrPermission
			}
			return mem(info)
		}
	})
	_, mi2 := wireTorrent(t, 3)
	ot, err := oc.AddTorrent(mi2, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitTorrentState(t, ot, StateDownloading)
	ot.Stop()
	fail.Store(true)
	if _, err := ot.ResumeData(); err == nil {
		t.Fatal("no storage: no error")
	}
	fail.Store(false)
	ot.Start()
	ot.Pause()
	ot.Pause()
}

// TestAnnounceAfterDone starts again a torrent that finished its
// download: its announces begin with the download done.
func TestAnnounceAfterDone(t *testing.T) {
	sdir, mi := wireTorrent(t, 2)
	seeder, _ := seed(t, sdir, mi)
	c := newTestClient(t, t.TempDir(), memStorage, func(c *Config) { c.DisableTrackers = false })
	tor, err := c.AddTorrent(mi, &AddOptions{Peers: []string{addrOf(seeder)}, Trackers: []string{"http://127.0.0.1:1/announce"}})
	if err != nil {
		t.Fatal(err)
	}
	waitDone(t, tor)
	tor.Pause()
	tor.Start()
	waitFor(t, "announce tried", func() bool {
		for _, tr := range tor.Trackers() {
			if !tr.Next.IsZero() {
				return true
			}
		}
		return false
	})
}
