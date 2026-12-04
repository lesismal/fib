package bittorrent

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/bittorrent/bencode"
	"github.com/lesismal/fib/bittorrent/dht"
	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bittorrent/peer"
)

func TestStringers(t *testing.T) {
	for s, want := range map[State]string{
		StateMetadata: "metadata", StateChecking: "checking", StateDownloading: "downloading",
		StateSeeding: "seeding", StatePaused: "paused", StateStopped: "stopped",
		StateRemoved: "removed", StateError: "error", State(99): "State(99)",
	} {
		if got := s.String(); got != want {
			t.Fatalf("State %d: %q, want %q", int(s), got, want)
		}
	}
	if got := EventMetadata.String(); got != "metadata" {
		t.Fatalf("EventMetadata: %q", got)
	}
	if got := EventType(99).String(); got != "EventType(99)" {
		t.Fatalf("EventType(99): %q", got)
	}
	if got := Source(0).String(); got != "none" {
		t.Fatalf("Source(0): %q", got)
	}
	if got := (SourceTracker | SourcePEX).String(); got != "tracker+pex" {
		t.Fatalf("tracker+pex: %q", got)
	}
}

func TestConfigDefaults(t *testing.T) {
	var cfg Config
	cfg.setDefaults()
	if cfg.ListenAddr != DefaultListenAddr || cfg.Storage == nil {
		t.Fatalf("defaults: %q %v", cfg.ListenAddr, cfg.Storage != nil)
	}
	if EncryptionAllow.policy() == EncryptionPrefer.policy() {
		t.Fatal("allow and prefer the same policy")
	}
}

func TestNewClientErrors(t *testing.T) {
	dir := t.TempDir()
	base := func() Config {
		return Config{DataDir: dir, DisableDHT: true, DisableLSD: true, DisableTrackers: true}
	}
	cfg := base()
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.DisableTCP, cfg.DisableUTP = true, true
	if _, err := NewClient(cfg); err == nil {
		t.Fatal("TCP and uTP both disabled: no error")
	}
	for _, addr := range []string{"no port", "127.0.0.1:port"} {
		cfg := base()
		cfg.ListenAddr = addr
		if _, err := NewClient(cfg); err == nil {
			t.Fatalf("listen address %q: no error", addr)
		}
	}
	// An engine config fib refuses.
	ecfg := fib.DefaultConfig()
	ecfg.Name = ""
	ecfg.WorkerCount = 0
	cfg = base()
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.Engine = &ecfg
	if c, err := NewClient(cfg); err == nil {
		c.Close()
		t.Fatal("bad engine config: no error")
	}
	// A DHT config the DHT refuses.
	cfg = base()
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.DisableDHT = false
	cfg.DHT = dht.Config{Routers: []string{}, PublicIP: netip.MustParseAddr("::1")}
	if c, err := NewClient(cfg); err == nil {
		c.Close()
		t.Fatal("bad DHT config: no error")
	}
}

// TestNewClientPortTaken binds a client to ports other sockets hold.
func TestNewClientPortTaken(t *testing.T) {
	dir := t.TempDir()
	// UDP taken: TCP binds, uTP cannot.
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	port := pc.LocalAddr().(*net.UDPAddr).Port
	cfg := Config{DataDir: dir, ListenAddr: net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), DisableDHT: true, DisableLSD: true, DisableTrackers: true}
	if c, err := NewClient(cfg); err == nil {
		c.Close()
		t.Log("UDP port shared")
	}
	// uTP only, on the UDP port taken.
	cfg.DisableTCP = true
	if c, err := NewClient(cfg); err == nil {
		c.Close()
		t.Log("UDP port shared")
	}
	// TCP taken.
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	tport := ln.Addr().(*net.TCPAddr).Port
	for _, utp := range []bool{false, true} {
		cfg := Config{DataDir: dir, ListenAddr: net.JoinHostPort("127.0.0.1", strconv.Itoa(tport)), DisableDHT: true, DisableLSD: true, DisableTrackers: true, DisableUTP: !utp}
		if c, err := NewClient(cfg); err == nil {
			c.Close()
			t.Log("TCP port shared")
		}
	}
}

func TestNewClientVariants(t *testing.T) {
	dir := t.TempDir()
	ecfg := fib.DefaultConfig()
	ecfg.Name = ""
	// uTP off with the UDP port still needed (trackers), on an engine of
	// a config given, encryption allowed.
	c := newTestClient(t, dir, func(c *Config) {
		c.DisableUTP = true
		c.DisableTrackers = false
		c.Engine = &ecfg
		c.Encryption = EncryptionAllow
	})
	if c.Port() == 0 || c.DHT() != nil || c.PeerID() == ([20]byte{}) {
		t.Fatal("client accessors")
	}
	if a := c.Addr(); a.Port() != uint16(c.Port()) || !a.Addr().Is4() {
		t.Fatalf("Addr %v", a)
	}
	// An address the listen host does not parse as an IP.
	c.cfg.ListenAddr = "localhost:0"
	if a := c.Addr(); !a.Addr().IsUnspecified() {
		t.Fatalf("Addr of a host name: %v", a)
	}
	// Not DHT datagrams of an IPv6 source and a PORT of port zero or of
	// an IPv6 node, without the DHT: nothing to do.
	c.onUDP(netip.MustParseAddrPort("[2001:db8::1]:6881"), []byte("d1:ai0ee"))
	c.addDHTNode(netip.MustParseAddrPort("10.0.0.1:0"))
	c.addDHTNode(netip.MustParseAddrPort("[2001:db8::1]:6881"))

	// IPv6 loopback, where the host has it.
	c6, err := NewClient(Config{DataDir: dir, ListenAddr: "[::1]:0", DisableDHT: true, DisableLSD: true, DisableTrackers: true, DisableUTP: true})
	if err == nil {
		c6.Close()
	}
}

func TestClientDHTFilter(t *testing.T) {
	dir := t.TempDir()
	filter := func(netip.AddrPort) bool { return true }
	for _, own := range []func(netip.AddrPort) bool{nil, filter} {
		c := newTestClient(t, dir, func(c *Config) {
			c.DisableDHT = false
			c.DHTIPv6 = true
			c.Filter = filter
			c.DHT = dht.Config{Routers: []string{}, Filter: own}
		})
		if c.DHT() == nil || c.dht6 == nil {
			t.Fatal("no DHT")
		}
		c.addDHTNode(netip.MustParseAddrPort("127.0.0.1:1"))
		c.addDHTNode(netip.MustParseAddrPort("[::1]:1"))
		c.onUDP(netip.MustParseAddrPort("[::1]:1"), []byte("d1:ai0ee"))
		c.Close()
	}
}

// writeTorrentFile writes mi as a .torrent file.
func writeTorrentFile(t *testing.T, dir string, mi *metainfo.MetaInfo) string {
	t.Helper()
	b, err := bencode.Marshal(mi)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "t.torrent")
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestClientAddErrors(t *testing.T) {
	sdir := t.TempDir()
	testFiles(t, sdir, "content", 40_000)
	mi := buildTorrent(t, sdir, "content", metainfo.Hybrid, 16<<10)
	c := newTestClient(t, t.TempDir(), memStorage)
	if _, err := c.AddTorrent(&metainfo.MetaInfo{}, nil); err == nil {
		t.Fatal("no info: no error")
	}
	if _, err := c.AddTorrentFile(filepath.Join(sdir, "missing.torrent"), nil); err == nil {
		t.Fatal("missing file: no error")
	}
	tor, err := c.AddTorrentFile(writeTorrentFile(t, sdir, mi), &AddOptions{Paused: true, Trackers: []string{"http://127.0.0.1:1/announce"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddTorrent(mi, nil); !errors.Is(err, ErrTorrentExists) {
		t.Fatalf("added twice: %v", err)
	}
	if _, err := c.AddMagnet("not a magnet", nil); err == nil {
		t.Fatal("bad magnet: no error")
	}
	if _, err := c.AddMagnet(mi.Magnet().String(), &AddOptions{Seed: true, Resume: []byte("x")}); !errors.Is(err, ErrSeedResume) {
		t.Fatalf("seed with resume: %v", err)
	}
	if _, err := c.AddMagnet(mi.Magnet().String(), nil); !errors.Is(err, ErrTorrentExists) {
		t.Fatalf("magnet added twice: %v", err)
	}
	// A torrent of the server's but not the client's: the server says it
	// exists.
	ih2 := mi.Info.InfoHashV2()
	other := newTorrent(c, metainfo.InfoHash{}, ih2, AddOptions{})
	if err := c.register(other); !errors.Is(err, ErrTorrentExists) {
		t.Fatalf("register under the v2 hash: %v", err)
	}
	// Found by the v2 hash, truncated.
	if got, ok := c.Torrent([20]byte(ih2.Truncate())); !ok || got != tor {
		t.Fatal("not found by its v2 hash")
	}
	if _, ok := c.Torrent([20]byte{1}); ok {
		t.Fatal("found an unknown hash")
	}
	// Accessors of the torrent.
	if tor.InfoHash() != mi.Info.InfoHashV1() || tor.InfoHashV2() != ih2 || tor.Name() != "content" || tor.Info() == nil || tor.Err() != nil {
		t.Fatal("torrent accessors")
	}
	if m := tor.MetaInfo(); m == nil || m.Announce != "http://127.0.0.1:1/announce" {
		t.Fatalf("MetaInfo: %+v", m)
	}
	tor.SetSequential(true)
	tor.SetFilePriority(99, PriorityHigh)
	for _, f := range tor.Files() {
		if f.Path() == "" || f.Offset() < 0 {
			t.Fatal("file accessors")
		}
	}
	tor.AddPeers("localhost:1", "no such host name.invalid:1", "bad")
	select {
	case <-tor.Removed():
		t.Fatal("removed")
	default:
	}
	// A second torrent, for the sort of Torrents.
	sdir2 := t.TempDir()
	testFiles(t, sdir2, "other", 20_000)
	mi2 := buildTorrent(t, sdir2, "other", metainfo.V1, 16<<10)
	if _, err := c.AddTorrent(mi2, &AddOptions{Paused: true}); err != nil {
		t.Fatal(err)
	}
	if n := len(c.Torrents()); n != 2 {
		t.Fatalf("%d torrents", n)
	}
	if err := tor.Remove(false); err != nil {
		t.Fatal(err)
	}
	if err := tor.Remove(false); err != nil {
		t.Fatal(err)
	}
	tor.Start()
	tor.Pause()
	c.Close()
	if _, err := c.AddTorrent(mi, nil); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("add to a closed client: %v", err)
	}
}

func TestMagnetAccessors(t *testing.T) {
	c := newTestClient(t, t.TempDir(), memStorage)
	ih := metainfo.InfoHash{1, 2, 3}
	m := &metainfo.Magnet{InfoHash: ih, Name: "named", Peers: []string{"127.0.0.1:1", "bad"}}
	tor, err := c.AddMagnet(m.String(), &AddOptions{Paused: true})
	if err != nil {
		t.Fatal(err)
	}
	if tor.Name() != "named" || tor.MetaInfo() != nil || tor.Files() != nil || tor.Info() != nil {
		t.Fatal("magnet accessors")
	}
	tor.SetFilePriority(0, PriorityHigh)
	if _, err := tor.ResumeData(); err == nil {
		t.Fatal("resume data before info: no error")
	}
	if err := tor.Recheck(); err == nil {
		t.Fatal("recheck before info: no error")
	}
	// A reader before the info dictionary: no length to seek from the
	// end of, a context that ends the read.
	r := tor.NewReader()
	defer r.Close()
	if _, err := r.Seek(0, io.SeekEnd); err == nil {
		t.Fatal("seek from the end before info: no error")
	}
	if _, err := r.Seek(5, io.SeekCurrent); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Seek(0, 99); err == nil {
		t.Fatal("bad whence: no error")
	}
	if _, err := r.Seek(-100, io.SeekStart); err == nil {
		t.Fatal("negative position: no error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.SetContext(ctx)
	if _, err := r.Read(make([]byte, 1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("read with a done context: %v", err)
	}
	r.SetContext(context.Background())
	// Closed during the wait for the info dictionary.
	r2 := tor.NewReader()
	go func() { time.Sleep(20 * time.Millisecond); r2.Close() }()
	if _, err := r2.Read(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("read closed: %v", err)
	}
	// Removed during the wait.
	go func() { time.Sleep(20 * time.Millisecond); tor.Remove(false) }()
	if _, err := r.Read(make([]byte, 1)); !errors.Is(err, errTorrentGone) {
		t.Fatalf("read of a removed torrent: %v", err)
	}
	tor.setWindow(r, 0, 1)
}

func TestReaderEdges(t *testing.T) {
	sdir := t.TempDir()
	files := testFiles(t, sdir, "content", 50_000)
	mi := buildTorrent(t, sdir, "content", metainfo.V1, 16<<10)
	_, tor := seed(t, sdir, mi)
	r := tor.NewReader()
	r.length = -1 // as a reader made before the info dictionary
	if n, err := r.Seek(-10, io.SeekEnd); err != nil || n != 50_000-10 {
		t.Fatalf("seek from the end: %d %v", n, err)
	}
	r.length = -1
	got := make([]byte, 10)
	if _, err := io.ReadFull(r, got); err != nil || !bytes.Equal(got, files["content"][50_000-10:]) {
		t.Fatalf("read: %v", err)
	}
	if n, err := r.Read(nil); n != 0 || err != io.EOF {
		t.Fatalf("read at the end: %d %v", n, err)
	}
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if n, err := r.Read(nil); n != 0 || err != nil {
		t.Fatalf("empty read: %d %v", n, err)
	}
	r.Close()
	if _, err := r.Read(got); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("read closed: %v", err)
	}
	tor.setWindow(r, 0, 1) // closed: no window
	// A piece had whose data is gone.
	if err := os.Truncate(filepath.Join(sdir, "content"), 100); err != nil {
		t.Fatal(err)
	}
	r3 := tor.NewReader()
	if _, err := r3.Seek(40_000, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := r3.Read(got); err == nil {
		t.Fatal("read of data gone: no error")
	}
	r3.Close()
	// A piece not had, waited for until the context ends, then until the
	// torrent is removed.
	tor.mu.Lock()
	tor.pieces[1].have = false
	tor.mu.Unlock()
	r2 := tor.NewReader()
	defer r2.Close()
	if _, err := r2.Seek(16<<10, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	r2.SetContext(ctx)
	if _, err := r2.Read(got); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read with a context: %v", err)
	}
	r2.SetContext(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); tor.Remove(false) }()
	if _, err := r2.Read(got); !errors.Is(err, errTorrentGone) {
		t.Fatalf("read of a removed torrent: %v", err)
	}
}

func TestStorageErrors(t *testing.T) {
	sdir := t.TempDir()
	testFiles(t, sdir, "content", 30_000, 30_000)
	mi := buildTorrent(t, sdir, "content", metainfo.V1, 16<<10)
	info := mi.Info
	dst := t.TempDir()
	st, err := NewFileStorage(dst, FileStorageOptions{})(info)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReadAt(99, make([]byte, 1), 0); err == nil {
		t.Fatal("read of file 99: no error")
	}
	if _, err := st.WriteAt(-1, make([]byte, 1), 0); err == nil {
		t.Fatal("write of file -1: no error")
	}
	if _, _, err := st.(StatStorage).Stat(99); err == nil {
		t.Fatal("stat of file 99: no error")
	}
	// A file where the directory of the files is to be.
	if err := os.WriteFile(filepath.Join(dst, "content"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := st.WriteAt(0, []byte("x"), 0); err == nil {
		t.Fatal("write below a file: no error")
	}
	if err := writeData(st, info, 0, make([]byte, 10)); err == nil {
		t.Fatal("writeData below a file: no error")
	}
	st.Close()
	if _, err := st.ReadAt(0, make([]byte, 1), 0); !errors.Is(err, errStorageClosed) {
		t.Fatalf("read of a closed storage: %v", err)
	}

	// Memory storage: a v2-only torrent's key, files out of range, short
	// reads.
	mi2 := buildTorrent(t, sdir, "content", metainfo.V2, 16<<10)
	open := NewMemoryStorage()
	ms, err := open(mi2.Info)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := open(mi2.Info); again != ms {
		t.Fatal("memory storage not kept")
	}
	m := ms.(*MemoryStorage)
	if _, _, err := m.Stat(99); err == nil {
		t.Fatal("stat of file 99: no error")
	}
	if _, _, err := m.Stat(0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat of a file never written: %v", err)
	}
	if _, err := m.ReadAt(99, nil, 0); err == nil {
		t.Fatal("read of file 99: no error")
	}
	if _, err := m.WriteAt(99, nil, 0); err == nil {
		t.Fatal("write of file 99: no error")
	}
	if _, err := m.WriteAt(0, []byte("abc"), 0); err != nil {
		t.Fatal(err)
	}
	if n, err := m.ReadAt(0, make([]byte, 10), 1); n != 2 || err != io.EOF {
		t.Fatalf("short read: %d %v", n, err)
	}
	// Writes in one clock tick still get later times.
	m.last = time.Now().Add(time.Hour)
	m.touchLocked(0)
	if err := readData(m, mi2.Info, 0, make([]byte, 100)); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short readData: %v", err)
	}
	if err := readData(shortStorage{}, mi2.Info, 0, make([]byte, 100)); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short readData without an error: %v", err)
	}
}

// shortStorage reads less than asked, without an error.
type shortStorage struct{}

func (shortStorage) ReadAt(int, []byte, int64) (int, error)  { return 0, nil }
func (shortStorage) WriteAt(int, []byte, int64) (int, error) { return 0, nil }
func (shortStorage) Close() error                            { return nil }

func TestPlanResumeErrors(t *testing.T) {
	sdir := t.TempDir()
	testFiles(t, sdir, "content", 30_000, 30_000)
	mi := buildTorrent(t, sdir, "content", metainfo.V1, 16<<10)
	info := mi.Info
	st, _ := NewMemoryStorage()(info)
	ih := info.InfoHashV1()
	n := info.PieceCount()
	have := peer.NewBitfield(n)
	enc := func(b resumeBlob) []byte {
		data, err := bencode.Marshal(&b)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	files := make([]resumeFile, len(info.FileList()))
	for name, b := range map[string]resumeBlob{
		"no hash":     {Version: resumeVersion, Pieces: have.Bytes(), Files: files},
		"bad trusted": {Version: resumeVersion, InfoHash: ih[:], Pieces: have.Bytes(), Trusted: []byte{1, 2, 3, 4, 5, 6}, Files: files},
		"files":       {Version: resumeVersion, InfoHash: ih[:], Pieces: have.Bytes(), Files: files[:1]},
	} {
		if _, err := planResume(st, info, enc(b)); err == nil {
			t.Fatalf("%s: no error", name)
		}
	}
	// A file whose stat fails otherwise is read as changed; a piece
	// neither had nor trusted is skipped.
	plan, err := planResume(failStat{st}, info, enc(resumeBlob{Version: resumeVersion, InfoHash: ih[:], Pieces: have.Bytes(), Files: files}))
	if err != nil {
		t.Fatal(err)
	}
	if plan[0] != resumeCheck {
		t.Fatalf("plan %v", plan)
	}
	ws, _ := NewMemoryStorage()(info)
	for i := range info.FileList() {
		_, _ = ws.WriteAt(i, make([]byte, 30_000), 0)
	}
	for i := range files {
		size, mt, _ := ws.(StatStorage).Stat(i)
		files[i] = resumeFile{Size: size, MTime: mt.UnixNano()}
	}
	plan, err = planResume(ws, info, enc(resumeBlob{Version: resumeVersion, InfoHash: ih[:], Pieces: have.Bytes(), Files: files}))
	if err != nil {
		t.Fatal(err)
	}
	if plan[0] != resumeSkip {
		t.Fatalf("plan %v", plan)
	}
}

// failStat fails every Stat with an error other than not existing.
type failStat struct{ Storage }

func (failStat) Stat(int) (int64, time.Time, error) { return 0, time.Time{}, errors.New("stat failed") }

func TestHashProof(t *testing.T) {
	layer := make([]byte, 8*32)
	for i := range layer {
		layer[i] = byte(i)
	}
	if got := hashProof(layer, 0, 0, 2, 3); len(got) != 32*(2+2) {
		t.Fatalf("proof of %d bytes", len(got))
	}
}

func TestResolveAddrPort(t *testing.T) {
	if ap, err := resolveAddrPort("localhost:80"); err != nil || ap.Port() != 80 {
		t.Fatalf("localhost: %v %v", ap, err)
	}
	if _, err := resolveAddrPort("bad"); err == nil {
		t.Fatal("bad: no error")
	}
	if got := appendTrackers(nil, []string{"a", "b"}); len(got) != 2 {
		t.Fatalf("appendTrackers %v", got)
	}
	if !strings.Contains(remoteAddrPort(fakeAddr{}).String(), "1.2.3.4") {
		t.Fatal("remoteAddrPort of another net.Addr")
	}
	if remoteAddrPort(nil).IsValid() {
		t.Fatal("remoteAddrPort of nil")
	}
	if !remoteAddrPort(&net.UDPAddr{IP: net.IPv4(1, 2, 3, 4), Port: 1}).IsValid() {
		t.Fatal("remoteAddrPort of UDP")
	}
	if _, _, _, ok := parseLSD([]byte("BT-SEARCH * HTTP/1.1\r\nbad header\r\n\r\n")); ok {
		t.Fatal("malformed BT-SEARCH parsed")
	}
	if len(dialEncryption(EncryptionAllow)) != 2 {
		t.Fatal("dialEncryption")
	}
}

type fakeAddr struct{}

func (fakeAddr) Network() string { return "fake" }
func (fakeAddr) String() string  { return "1.2.3.4:5" }
