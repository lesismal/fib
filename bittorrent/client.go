package bittorrent

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/bittorrent/dht"
	"github.com/lesismal/fib/bittorrent/metainfo"
	"github.com/lesismal/fib/bittorrent/peer"
	"github.com/lesismal/fib/bittorrent/peer/mse"
	"github.com/lesismal/fib/bittorrent/tracker"
	"github.com/lesismal/fib/bittorrent/utp"
	fibhttp "github.com/lesismal/fib/http"
)

type dhtNode = dht.Node

// Encryption is how a client uses Message Stream Encryption (MSE/PE).
type Encryption uint8

// The encryption policies.
const (
	// EncryptionPrefer dials with MSE, selecting RC4, and dials again in
	// plaintext when the peer refuses; it accepts both. Most clients do
	// this by default.
	EncryptionPrefer Encryption = iota
	// EncryptionAllow dials in plaintext, and again with MSE when the
	// peer refuses; it accepts both, and selects plaintext where the
	// initiator offers it: the cheapest.
	EncryptionAllow
	// EncryptionRequire dials and accepts only MSE with RC4.
	EncryptionRequire
)

func (e Encryption) policy() mse.Policy {
	switch e {
	case EncryptionAllow:
		return mse.Allow
	case EncryptionRequire:
		return mse.Require
	}
	return mse.Prefer
}

// Defaults of a Config.
const (
	DefaultListenAddr         = ":6881"
	DefaultMaxConns           = 200
	DefaultMaxConnsPerTorrent = 50
	DefaultMaxHalfOpen        = 32
	DefaultDialsPerTick       = 8
	DefaultUploadSlots        = 4
	DefaultUTPDialTimeout     = 5 * time.Second
	DefaultDHTRetryInterval   = time.Minute
	DefaultLSDInterval        = 5 * time.Minute
	DefaultEventQueue         = 4096
	// DefaultUTPMaxConns is the least bound on the uTP socket's
	// connections, dials and incoming ones together, open or closing.
	DefaultUTPMaxConns = 512
)

// Config configures a Client. Its zero value is a working client that
// stores in the working directory, listens on DefaultListenAddr, and
// speaks TCP, uTP, MSE, the DHT, PEX, LSD and trackers.
type Config struct {
	// DataDir is where the default storage keeps the torrents' files; the
	// working directory when empty.
	DataDir string
	// Storage opens each torrent's storage, in place of files below
	// DataDir (NewFileStorage); NewMemoryStorage keeps them in memory.
	Storage StorageOpener
	// Preallocate gives the default storage's files their full size when
	// first written (see FileStorageOptions).
	Preallocate bool
	// ListenAddr is the "host:port" the client accepts peers on, the same
	// port for TCP and UDP, which uTP, the DHT and UDP trackers share; a
	// zero port picks one that is free for both. DefaultListenAddr when
	// empty.
	ListenAddr string
	// PeerIDPrefix begins the client's peer ID; peer.DefaultPeerIDPrefix
	// when empty.
	PeerIDPrefix string
	// Encryption is the MSE policy, EncryptionPrefer by default.
	Encryption Encryption
	// MaxConns bounds the client's peer connections, MaxConnsPerTorrent
	// a torrent's, MaxHalfOpen the dials in flight, and DialsPerTick the
	// new dials a torrent starts each second; their Defaults when zero.
	// Incoming connections count against MaxConns while they handshake,
	// as dials do, and at most the first MaxHalfOpen (fixed when the
	// client starts) handshake at once: past those a peer's connection is
	// closed as it arrives.
	// These, the rates, UploadSlots, SeedRatio and SeedTime are the
	// client's first Limits, which Client.SetLimits changes while it runs
	// and AddOptions.Limits overrides per torrent.
	MaxConns, MaxConnsPerTorrent, MaxHalfOpen, DialsPerTick int
	// UploadRate and DownloadRate bound the payload bytes per second of
	// all torrents together; zero is unlimited.
	UploadRate, DownloadRate int
	// UploadSlots is how many peers a torrent uploads to at once, beside
	// the optimistic unchoke; DefaultUploadSlots when zero.
	UploadSlots int
	// The Disable flags turn off what they name: TCP or uTP (one must
	// stay), the DHT (BEP 5), peer exchange (BEP 11), local service
	// discovery (BEP 14), and trackers.
	DisableTCP, DisableUTP, DisableDHT, DisablePEX, DisableLSD, DisableTrackers bool
	// SeedRatio pauses a torrent once it has uploaded this many times its
	// size; SeedTime once it has seeded this long. Zero is unlimited.
	SeedRatio float64
	SeedTime  time.Duration
	// DHT configures the DHT node: Routers nil bootstraps from the public
	// routers, an empty slice from none (with the nodes of torrents and
	// of peers' PORT messages only). Send is the client's.
	DHT dht.Config
	// DHTIPv6 runs a second DHT node for IPv6 (BEP 32) on the same port.
	DHTIPv6 bool
	// DHTState is the DHT nodes' state, as Client.DHTState returned it
	// from an earlier run: each node takes its ID from it, and the nodes
	// of its routing table, when it has any, in place of
	// Config.DHT.Routers, so that a restart neither bootstraps from the
	// routers nor waits for their lookups. A state that does not decode,
	// or is of a newer version, is reported as an EventError wrapping
	// ErrDHTState, and the nodes bootstrap as without it. Unused with
	// DisableDHT.
	DHTState []byte
	// PeerSources are more sources of peers, beside trackers, the DHT and
	// LSD, for torrents that are not private.
	PeerSources []PeerSource
	// OnEvent, when set, hears the client's events in order, on a
	// goroutine of its own: it may call the client, and should be quick.
	OnEvent func(Event)
	// EventQueue bounds the events waiting for OnEvent while it runs;
	// DefaultEventQueue when zero. Past it the oldest piece and peer
	// events (EventPieceVerified, EventHashFailed, EventPeerConnected,
	// EventPeerDisconnected) are dropped to make room, and new ones are
	// dropped when no older one is left to drop; the other events are
	// never dropped, and take the queue past the bound when they must.
	// OnEvent hears an EventDropped after the events it missed, and
	// Client.DroppedEvents counts them all.
	EventQueue int
	// MinAnnounceInterval is the least time between a torrent's announces
	// to its trackers, whatever their interval; one second when zero.
	MinAnnounceInterval time.Duration
	// UTPMaxConns bounds the connections of the uTP socket, dials and
	// incoming ones, open or closing (utp.Config.MaxConns): a SYN past it
	// is dropped. When zero, DefaultUTPMaxConns or twice MaxConns and
	// MaxHalfOpen, whichever is more.
	UTPMaxConns int
	// UTPDialTimeout bounds a uTP dial before TCP is tried; three times it
	// when TCP is disabled. DefaultUTPDialTimeout when zero.
	UTPDialTimeout time.Duration
	// DHTRetryInterval is how often a torrent without peers looks itself
	// up in the DHT; DefaultDHTRetryInterval when zero.
	DHTRetryInterval time.Duration
	// LSDInterval is how often a torrent is announced on the local
	// network; DefaultLSDInterval when zero.
	LSDInterval time.Duration
	// Engine configures the client's fib engine; fib.DefaultConfig when
	// nil. It is ignored with SharedEngine.
	Engine *fib.Config
	// SharedEngine, when set, is a running engine of the caller's that the
	// client serves on in place of an engine of its own: it adds its TCP
	// and UDP bindings to it (Engine.AddBinding), dials from it, and on
	// Close removes those bindings and closes the connections it made,
	// leaving the engine, its other bindings and their connections
	// running. NewClient waits for the engine's event loop, so it must not
	// be called from a callback that loop runs.
	SharedEngine *fib.Engine
	// Filter, when set, is asked about each peer's address before the
	// client deals with it, with the meaning of fib's Binding.Filter: true
	// serves the peer. A peer it refuses is closed as soon as it connects
	// over TCP, has its uTP SYN ignored, is neither dialed nor kept as a
	// candidate when trackers, the DHT, PEX, LSD, magnet links, AddPeers or
	// PeerSources name it, and, as a DHT node, gets no answers and enters
	// no routing table (dht.Config.Filter). A connected peer whose
	// extension handshake names a listening port Filter refuses is closed
	// too, as a ban by that address would close it. Trackers and web
	// seeds are URLs, not peers, and are not asked about. It is given
	// addresses with an IPv4 address mapped into IPv6 unmapped.
	//
	// It is asked every time, never once per address, on the event loops
	// and the client's goroutines, so it must be quick and must not block;
	// one whose answers change, say one that reads its policy through an
	// atomic pointer, applies them from the next peer on. The connections
	// already open are not asked again until Refilter. Banned peers (Ban)
	// are refused besides, whatever Filter says.
	Filter func(peer netip.AddrPort) bool
	// URLFilter, when set, is asked about each address the client is about
	// to connect to for a tracker or a web seed, the URLs a torrent or a
	// magnet link names, with Filter's meaning: true
	// connects. It sees the address a name resolved to, right before the
	// connect, each of a name's addresses in turn until it grants one, so
	// that a rule on addresses, say one refusing loopback, private and
	// link-local ones, holds against names that resolve to them and
	// against redirects too: an HTTP tracker or web seed is dialed with
	// the address it granted, and a UDP tracker sent to it. A URL none of
	// whose addresses it grants fails as one that cannot be reached. Nil
	// connects to every address, which lets whoever writes a torrent have
	// the client make requests to the hosts of its network. It runs on the
	// client's goroutines and must not block. It is given addresses with an
	// IPv4 address mapped into IPv6 unmapped.
	URLFilter func(addr netip.AddrPort) bool

	// DiskWorkers is how many goroutines run the storage's reads and
	// writes and the pieces' hashing, which never run on a fib worker;
	// GOMAXPROCS, at most DefaultMaxDiskWorkers, when zero.
	DiskWorkers int
	// DiskQueueBytes bounds the received blocks waiting for storage: past
	// it the client stops reading from the peers that sent them until
	// half has been written. What reads already delivered may take it
	// past the bound. DefaultDiskQueueBytes when zero.
	DiskQueueBytes int64
}

func (cfg *Config) setDefaults() {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = DefaultListenAddr
	}
	if cfg.Storage == nil {
		dir := cfg.DataDir
		if dir == "" {
			dir = "."
		}
		cfg.Storage = NewFileStorage(dir, FileStorageOptions{Preallocate: cfg.Preallocate})
	}
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&cfg.MaxConns, DefaultMaxConns)
	def(&cfg.MaxConnsPerTorrent, DefaultMaxConnsPerTorrent)
	def(&cfg.MaxHalfOpen, DefaultMaxHalfOpen)
	def(&cfg.DialsPerTick, DefaultDialsPerTick)
	def(&cfg.UploadSlots, DefaultUploadSlots)
	def(&cfg.EventQueue, DefaultEventQueue)
	def(&cfg.UTPMaxConns, max(DefaultUTPMaxConns, 2*(cfg.MaxConns+cfg.MaxHalfOpen)))
	if cfg.MinAnnounceInterval <= 0 {
		cfg.MinAnnounceInterval = time.Second
	}
	if cfg.UTPDialTimeout <= 0 {
		cfg.UTPDialTimeout = DefaultUTPDialTimeout
	}
	if cfg.DHTRetryInterval <= 0 {
		cfg.DHTRetryInterval = DefaultDHTRetryInterval
	}
	if cfg.LSDInterval <= 0 {
		cfg.LSDInterval = DefaultLSDInterval
	}
	if cfg.DiskWorkers <= 0 {
		cfg.DiskWorkers = diskWorkers()
	}
	if cfg.DiskQueueBytes <= 0 {
		cfg.DiskQueueBytes = DefaultDiskQueueBytes
	}
}

// Client is a BitTorrent client: one fib engine, its own or a shared one
// (Config.SharedEngine), one port for TCP and UDP, and the torrents it
// downloads and seeds.
type Client struct {
	cfg    Config
	peerID [20]byte
	key    uint32
	port   int

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	engine     *fib.Engine
	engineDone chan error // nil on a SharedEngine
	tcpBinding int        // index of the TCP binding, -1 without one
	server     *peer.Server
	utp        *utp.Socket
	udpTracker *tracker.UDPClient
	httpClient *fibhttp.Client
	trackers   *tracker.Client
	dht4, dht6 *dht.Node
	dhtReady   chan struct{}
	lsd        *lsd
	ownAddrs   map[netip.Addr]bool

	// The limits SetLimits changes, and the rate limiters they set.
	limMu    sync.Mutex
	limits   atomic.Pointer[Limits]
	up, down limiter
	disk     *diskPool
	// pieceBufs is the bytes of the piece buffers held (allocPieceBuf).
	pieceBufs atomic.Int64

	conns    atomic.Int64
	halfOpen atomic.Int64
	closing  atomic.Bool

	mu       sync.Mutex
	torrents map[[20]byte]*Torrent

	banMu sync.Mutex
	bans  map[netip.AddrPort]time.Time

	evMu     sync.Mutex
	evCond   sync.Cond
	events   []Event
	evSpare  []Event // the slice dispatch handed out last, for reuse
	evClosed bool
	evDone   chan struct{}
	// evDrops counts the events dropped since the last EventDropped;
	// evDropped all of them.
	evDrops   int
	evDropped atomic.Int64
}

// ErrTorrentExists is what adding a torrent the client has already gets.
var ErrTorrentExists = errors.New("bittorrent: torrent already added")

// NewClient starts a client.
func NewClient(cfg Config) (*Client, error) {
	cfg.setDefaults()
	if cfg.DisableTCP && cfg.DisableUTP {
		return nil, errors.New("bittorrent: TCP and uTP both disabled")
	}
	c := &Client{
		cfg: cfg, peerID: peer.NewPeerID(cfg.PeerIDPrefix), key: rand.Uint32(),
		torrents: map[[20]byte]*Torrent{}, bans: map[netip.AddrPort]time.Time{},
		dhtReady: make(chan struct{}), evDone: make(chan struct{}),
		ownAddrs: map[netip.Addr]bool{},
	}
	c.evCond.L = &c.evMu
	lim := cfg.limits()
	c.limits.Store(&lim)
	c.up.setRate(int64(lim.UploadRate))
	c.down.setRate(int64(lim.DownloadRate))
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.disk = newDiskPool(cfg.DiskWorkers, cfg.DiskQueueBytes)
	c.server = peer.NewServer(peer.Config{
		PeerID:     c.peerID,
		DHT:        !cfg.DisableDHT,
		Encryption: cfg.Encryption.policy(),
		// Incoming connections handshaking are half-open, as dials are.
		MaxHandshaking: cfg.MaxHalfOpen,
	})
	if err := c.listen(); err != nil {
		c.shutdown()
		return nil, err
	}
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, a := range addrs {
			if p, err := netip.ParsePrefix(a.String()); err == nil {
				c.ownAddrs[p.Addr().Unmap()] = true
			}
		}
	}
	if !cfg.DisableDHT && c.utp != nil {
		if err := c.startDHT(); err != nil {
			c.shutdown()
			return nil, err
		}
	} else {
		close(c.dhtReady)
	}
	if !cfg.DisableLSD {
		// Without multicast (a container, a host without a route for
		// it) the client goes on without local discovery.
		if l, err := startLSD(c); err == nil {
			c.lsd = l
		}
	}
	go c.dispatch()
	c.wg.Add(1)
	go c.tickLoop()
	return c, nil
}

// listen starts the engine and binds the port: TCP for peer.Server, and
// UDP for uTP, the DHT and UDP trackers, sorted by first byte. A zero port
// takes the one the system gives TCP, and tries again if UDP has it taken.
func (c *Client) listen() error {
	engine := c.cfg.SharedEngine
	if engine == nil {
		ecfg := fib.DefaultConfig()
		if c.cfg.Engine != nil {
			ecfg = *c.cfg.Engine
		}
		if ecfg.Name == "" {
			ecfg.Name = "bittorrent"
		}
		ecfg.LogSettings = false
		e, err := fib.New(ecfg)
		if err != nil {
			return err
		}
		engine = e
		c.engineDone = make(chan error, 1)
		go func() { c.engineDone <- engine.Run() }()
	}
	c.engine = engine
	c.tcpBinding = -1
	hcfg := fibhttp.DefaultClientConfig()
	hcfg.Timeout = time.Minute
	if c.cfg.URLFilter != nil {
		hcfg.Dial = c.urlDial
	}
	c.httpClient = fibhttp.NewClient(engine, hcfg)
	c.trackers = &tracker.Client{HTTP: tracker.NewHTTPClient(c.httpClient)}

	host, portStr, err := net.SplitHostPort(c.cfg.ListenAddr)
	if err != nil {
		return err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return fmt.Errorf("bittorrent: bad listen port %q", portStr)
	}
	needUDP := !c.cfg.DisableUTP || !c.cfg.DisableDHT || !c.cfg.DisableTrackers
	tcpNet, udpNet := "tcp", "udp"
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Unmap().Is4() {
			tcpNet, udpNet = "tcp4", "udp4"
		} else {
			tcpNet, udpNet = "tcp6", "udp6"
		}
	}
	addTCP := func(p int) (int, int, error) {
		i, err := engine.AddBinding(fib.Binding{Network: tcpNet, Addr: net.JoinHostPort(host, strconv.Itoa(p)), Handler: c.server, Filter: c.cfg.Filter})
		if err != nil {
			return -1, 0, err
		}
		addrs, err := engine.BindingAddrs(i)
		if err != nil || len(addrs) == 0 {
			_ = engine.RemoveBinding(i)
			return -1, 0, fmt.Errorf("bittorrent: no TCP address: %v", err)
		}
		return i, addrs[0].(*net.TCPAddr).Port, nil
	}
	addUDP := func(p int) (*utp.Socket, int, error) {
		ucfg := utp.Config{MaxConns: c.cfg.UTPMaxConns}
		if c.cfg.DisableUTP {
			ucfg.AcceptBacklog = -1
		}
		// Not the UDP binding's Filter: the port is the DHT's and the
		// UDP trackers' too, and trackers are not peers.
		ucfg.Accept = c.cfg.Filter
		s, err := utp.Listen(engine, udpNet, net.JoinHostPort(host, strconv.Itoa(p)), ucfg)
		if err != nil {
			return nil, 0, err
		}
		return s, s.Addr().(*net.UDPAddr).Port, nil
	}
	useTCP := !c.cfg.DisableTCP
	switch {
	case !needUDP:
		i, p, err := addTCP(port)
		if err != nil {
			return err
		}
		c.tcpBinding, c.port = i, p
		return nil
	case !useTCP:
		s, p, err := addUDP(port)
		if err != nil {
			return err
		}
		c.utp, c.port = s, p
	default:
		// One port number for both. A zero port lets one protocol pick a
		// free port and takes the same number for the other, trying again
		// when it is taken. TCP picks on even tries and UDP on odd ones:
		// TCP and UDP ports are handed out apart, and Windows reserves UDP
		// ports in blocks of a hundred or so, which a run of TCP picks can
		// fall in for dozens of tries (WSAEACCES).
		for try := 0; ; try++ {
			var err error
			if port != 0 || try%2 == 0 {
				var i, p int
				if i, p, err = addTCP(port); err != nil {
					return err
				}
				var s *utp.Socket
				if s, _, err = addUDP(p); err == nil {
					c.tcpBinding, c.utp, c.port = i, s, p
					break
				}
				_ = engine.RemoveBinding(i)
			} else {
				var s *utp.Socket
				var p int
				if s, p, err = addUDP(0); err != nil {
					return err
				}
				var i int
				if i, _, err = addTCP(p); err == nil {
					c.tcpBinding, c.utp, c.port = i, s, p
					break
				}
				_ = s.Close()
			}
			if port != 0 || try >= 64 {
				return err
			}
		}
	}
	c.utp.OnOther(c.onUDP)
	c.udpTracker = tracker.NewUDPClient(tracker.UDPClientConfig{
		Send:   func(to netip.AddrPort, b []byte) error { return c.utp.WriteTo(b, to) },
		Filter: c.cfg.URLFilter,
	})
	c.trackers.UDP = c.udpTracker
	if !c.cfg.DisableUTP {
		go c.serveUTP()
	}
	return nil
}

// serveUTP serves the connections peers start over uTP, as peer.Server's
// Serve, but closes one at once while the client's connections, its dials
// in flight and the incoming connections handshaking reach MaxConns:
// each costs goroutines and buffers before its handshake says which
// torrent it is for.
func (c *Client) serveUTP() {
	for {
		conn, err := c.utp.Accept()
		if err != nil {
			return
		}
		if c.connsFull() {
			_ = conn.Close()
			continue
		}
		c.server.ServeConn(conn)
	}
}

// connsFull reports the client's connections, dials and incoming
// handshakes at its MaxConns.
func (c *Client) connsFull() bool {
	return int(c.conns.Load()+c.halfOpen.Load())+c.server.Handshaking() >= c.lim().MaxConns
}

// onUDP takes the datagrams of the shared port that are not uTP: a
// bencoded dictionary, beginning with 'd', is the DHT's, and a UDP
// tracker's answer begins with its action, a zero byte.
func (c *Client) onUDP(from netip.AddrPort, b []byte) {
	from = netip.AddrPortFrom(from.Addr().Unmap(), from.Port())
	if len(b) > 0 && b[0] == 'd' {
		n := c.dht4
		if !from.Addr().Is4() {
			n = c.dht6
		}
		if n != nil {
			n.HandleDatagram(from, b)
		}
		return
	}
	if c.udpTracker != nil && tracker.IsUDPReply(b) {
		c.udpTracker.HandleDatagram(from, b)
	}
}

func (c *Client) startDHT() error {
	send := func(to netip.AddrPort, b []byte) { _ = c.utp.WriteTo(b, to) }
	cfg := c.cfg.DHT
	cfg.Send = send
	cfg.IPv6 = false
	if f := c.cfg.Filter; f != nil {
		if own := cfg.Filter; own != nil {
			cfg.Filter = func(a netip.AddrPort) bool { return f(a) && own(a) }
		} else {
			cfg.Filter = f
		}
	}
	v4, v6, err := decodeDHTState(c.cfg.DHTState)
	if err != nil {
		// The state is only a shortcut for the routers: bootstrap from
		// them as without it, and say why it was not used.
		c.emit(Event{Type: EventError, Err: fmt.Errorf("%w: %v", ErrDHTState, err)})
	}
	// Each node takes the ID of its state, and the nodes of its state in
	// place of the routers: a restart bootstraps from the nodes that were
	// in the table last time.
	cfg4, cfg6 := cfg, cfg
	cfg6.IPv6 = true
	if v4 != nil {
		cfg4.ID = v4.ID
		if len(v4.Nodes) > 0 {
			cfg4.Routers = []string{}
		}
	}
	if v6 != nil {
		cfg6.ID = v6.ID
		if len(v6.Nodes) > 0 {
			cfg6.Routers = []string{}
		}
	}
	n, err := dht.New(cfg4)
	if err != nil {
		return err
	}
	if v4 != nil {
		n.AddNodes(v4.Nodes...)
	}
	c.dht4 = n
	if c.cfg.DHTIPv6 {
		if n6, err := dht.New(cfg6); err == nil {
			if v6 != nil {
				n6.AddNodes(v6.Nodes...)
			}
			c.dht6 = n6
		}
	}
	go func() {
		defer close(c.dhtReady)
		ctx, cancel := context.WithTimeout(c.ctx, time.Minute)
		defer cancel()
		var wg sync.WaitGroup
		for _, n := range []*dht.Node{c.dht4, c.dht6} {
			if n != nil {
				wg.Add(1)
				go func() { defer wg.Done(); _ = n.Bootstrap(ctx) }()
			}
		}
		wg.Wait()
	}()
	return nil
}

// addDHTNode adds a node a peer's PORT message names (BEP 5).
func (c *Client) addDHTNode(a netip.AddrPort) {
	if a.Port() == 0 {
		return
	}
	n := c.dht4
	if !a.Addr().Is4() {
		n = c.dht6
	}
	if n != nil {
		n.AddNodes(dht.NodeInfo{Addr: a})
	}
}

// DHT returns the client's IPv4 DHT node, nil when disabled.
func (c *Client) DHT() *dht.Node { return c.dht4 }

// Port is the port the client accepts peers on, TCP and UDP.
func (c *Client) Port() int { return c.port }

// Addr is the address the client accepts peers on, with the listening
// address's host (unspecified when it had none).
func (c *Client) Addr() netip.AddrPort {
	host, _, _ := net.SplitHostPort(c.cfg.ListenAddr)
	ip, err := netip.ParseAddr(host)
	if err != nil {
		ip = netip.IPv4Unspecified()
	}
	return netip.AddrPortFrom(ip, uint16(c.port))
}

// PeerID is the client's peer ID.
func (c *Client) PeerID() [20]byte { return c.peerID }

// Engine is the client's fib engine: its own, or Config.SharedEngine.
func (c *Client) Engine() *fib.Engine { return c.engine }

func (c *Client) isOwnAddr(a netip.AddrPort) bool {
	if int(a.Port()) != c.port {
		return false
	}
	ip := a.Addr()
	return ip.IsLoopback() || ip.IsUnspecified() || c.ownAddrs[ip]
}

// AddTorrent adds the torrent of a .torrent file and starts it, unless
// opts says Paused. Its data is checked first: what storage already
// holds is kept.
func (c *Client) AddTorrent(mi *metainfo.MetaInfo, opts *AddOptions) (*Torrent, error) {
	if mi.Info == nil {
		return nil, errors.New("bittorrent: metainfo without an info dictionary")
	}
	var o AddOptions
	if opts != nil {
		o = *opts
	}
	if o.Seed && len(o.Resume) > 0 {
		return nil, ErrSeedResume
	}
	var ih metainfo.InfoHash
	var ih2 metainfo.InfoHashV2
	if mi.Info.HasV1() {
		ih = mi.Info.InfoHashV1()
	}
	if mi.Info.HasV2() {
		ih2 = mi.Info.InfoHashV2()
	}
	t := newTorrent(c, ih, ih2, o)
	t.trackers = appendTrackers(mi.Trackers(), o.Trackers)
	t.webSeeds = mi.URLList
	t.nodes = mi.Nodes
	if len(mi.PieceLayers) > 0 {
		t.layers = metainfo.PieceLayers{}
		for k, v := range mi.PieceLayers {
			t.layers[k] = v
		}
	}
	if err := c.register(t); err != nil {
		return nil, err
	}
	if c.dht4 != nil && !mi.Info.Private {
		c.dht4.AddTorrentNodes(mi.Nodes)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.setInfoLocked(mi.Info); err != nil {
		return t, err
	}
	t.begin(o)
	return t, nil
}

// AddTorrentFile adds the torrent of the .torrent file at path.
func (c *Client) AddTorrentFile(path string, opts *AddOptions) (*Torrent, error) {
	mi, err := metainfo.Load(path)
	if err != nil {
		return nil, err
	}
	return c.AddTorrent(mi, opts)
}

// AddMagnet adds the torrent of a magnet link (BEP 9): its info
// dictionary comes from peers, found through the link's trackers and
// peers, the DHT and the rest, and so= (BEP 53) selects its files.
func (c *Client) AddMagnet(uri string, opts *AddOptions) (*Torrent, error) {
	m, err := metainfo.ParseMagnet(uri)
	if err != nil {
		return nil, err
	}
	var o AddOptions
	if opts != nil {
		o = *opts
	}
	if o.Seed && len(o.Resume) > 0 {
		return nil, ErrSeedResume
	}
	t := newTorrent(c, m.InfoHash, m.InfoHashV2, o)
	t.name = m.Name
	if len(m.Trackers) > 0 {
		t.trackers = [][]string{m.Trackers}
	}
	t.trackers = appendTrackers(t.trackers, o.Trackers)
	t.webSeeds = m.WebSeeds
	t.selection = m.Select
	if err := c.register(t); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.begin(o)
	var peers []netip.AddrPort
	for _, p := range m.Peers {
		if ap, err := resolveAddrPort(p); err == nil {
			peers = append(peers, ap)
		}
	}
	t.addPeersLocked(SourceManual, false, peers)
	return t, nil
}

func appendTrackers(list [][]string, more []string) [][]string {
	out := append([][]string(nil), list...)
	for _, u := range more {
		out = append(out, []string{u})
	}
	return out
}

// begin starts a torrent just added, or leaves it paused.
func (t *Torrent) begin(o AddOptions) {
	var peers []netip.AddrPort
	for _, p := range o.Peers {
		if ap, err := resolveAddrPort(p); err == nil {
			peers = append(peers, ap)
		}
	}
	t.addPeersLocked(SourceManual, false, peers)
	if o.Paused {
		t.paused = true
		t.state = StatePaused
		return
	}
	t.startRunningLocked()
}

func (c *Client) register(t *Torrent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() {
		return net.ErrClosed
	}
	if _, ok := c.torrents[t.key]; ok {
		return ErrTorrentExists
	}
	if err := c.server.AddTorrent(t.pt); err != nil {
		if errors.Is(err, peer.ErrTorrentExists) {
			return ErrTorrentExists
		}
		return err
	}
	c.torrents[t.key] = t
	return nil
}

// Torrent returns the torrent of info hash ih: v1, or v2 truncated.
func (c *Client) Torrent(ih [20]byte) (*Torrent, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t, ok := c.torrents[ih]; ok {
		return t, true
	}
	// t.mu under c.mu: nothing takes c.mu while it holds a t.mu.
	for _, t := range c.torrents {
		v1, v2 := t.hashes()
		if [20]byte(v1) == ih || (!v2.IsZero() && [20]byte(v2.Truncate()) == ih) {
			return t, true
		}
	}
	return nil, false
}

// Torrents returns the client's torrents.
func (c *Client) Torrents() []*Torrent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*Torrent, 0, len(c.torrents))
	for _, t := range c.torrents {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return string(out[i].key[:]) < string(out[j].key[:]) })
	return out
}

// Close closes every torrent, telling their trackers, and the client. The
// storages' reads and writes under way are waited for; those queued are
// dropped.
func (c *Client) Close() error {
	if c.closing.Swap(true) {
		return nil
	}
	for _, t := range c.Torrents() {
		t.mu.Lock()
		t.stopRunningLocked()
		for pc := range t.peers {
			go pc.Close()
		}
		for pc := range t.dials {
			go pc.Close()
		}
		st := t.storage
		t.storage = nil
		if t.state != StateRemoved {
			t.state = StateRemoved
			close(t.removed)
		}
		t.mu.Unlock()
		if st != nil {
			_ = t.closeStorage(st, false)
		}
	}
	c.disk.close()
	c.cancel()
	// Wait a little for the stopped announces.
	waited := make(chan struct{})
	go func() { c.wg.Wait(); close(waited) }()
	select {
	case <-waited:
	case <-time.After(6 * time.Second):
	}
	c.shutdown()
	return nil
}

func (c *Client) shutdown() {
	c.cancel()
	c.disk.close()
	if c.lsd != nil {
		c.lsd.close()
	}
	for _, n := range []*dht.Node{c.dht4, c.dht6} {
		if n != nil {
			_ = n.Close()
		}
	}
	if c.udpTracker != nil {
		_ = c.udpTracker.Close()
	}
	if c.httpClient != nil {
		c.httpClient.Close()
	}
	if c.utp != nil {
		_ = c.utp.Close()
	}
	switch {
	case c.engineDone != nil:
		c.engine.Stop()
		<-c.engineDone
		_ = c.engine.Close()
	case c.engine != nil && c.tcpBinding >= 0:
		// On a shared engine, the binding goes with the connections it
		// accepted that are still open, which a done context closes at
		// once; those the client dialed it closed itself.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = c.engine.ShutdownBinding(ctx, c.tcpBinding)
	}
	c.evMu.Lock()
	c.evClosed = true
	c.evCond.Broadcast()
	c.evMu.Unlock()
}

// ban bans a peer by its ban address (see banKey) and closes its
// connections.
func (c *Client) ban(key netip.AddrPort, why error) {
	c.banMu.Lock()
	if _, ok := c.bans[key]; ok {
		c.banMu.Unlock()
		return
	}
	c.bans[key] = time.Now()
	c.banMu.Unlock()
	c.emit(Event{Type: EventPeerBanned, Peer: key, Err: why})
	go func() {
		for _, t := range c.Torrents() {
			t.mu.Lock()
			for conn, pc := range t.peers {
				if banAddr(pc) == key {
					go conn.Close()
				}
			}
			t.mu.Unlock()
		}
	}()
}

// banned reports a peer at addr, listening at listen, banned.
func (c *Client) banned(addr, listen netip.AddrPort) bool {
	c.banMu.Lock()
	defer c.banMu.Unlock()
	if len(c.bans) == 0 {
		return false
	}
	_, a := c.bans[banKey(addr, listen)]
	_, b := c.bans[netip.AddrPortFrom(addr.Addr(), 0)]
	_, d := c.bans[addr]
	return a || b || d
}

// Ban bans the peers at an IP address (port zero), or at an address and
// port, from every torrent.
func (c *Client) Ban(a netip.AddrPort) { c.ban(a, errors.New("banned")) }

// refuses reports whether Config.Filter refuses the peer at a, an address
// unmapped already.
func (c *Client) refuses(a netip.AddrPort) bool {
	return c.cfg.Filter != nil && !c.cfg.Filter(a)
}

// Refilter asks Config.Filter about the client's open peer connections
// again, by their remote addresses and the addresses the peers listen at,
// and closes those it now refuses, the ones still in their
// handshake too; it forgets the candidate addresses it refuses, so that
// they are dialed again only once a source names them again. Filter
// applies a changed policy to the peers that come after it on its own:
// Refilter is for those already there, after such a change. The closed
// connections end as any other does, with EventPeerDisconnected. It does
// nothing without a Filter.
func (c *Client) Refilter() {
	if c.cfg.Filter == nil {
		return
	}
	for _, t := range c.Torrents() {
		t.mu.Lock()
		for conn, pc := range t.peers {
			if c.refuses(pc.addr) || (pc.listen.IsValid() && c.refuses(pc.listen)) {
				go conn.Close()
			}
		}
		for conn, att := range t.dials {
			if c.refuses(att.cand.addr) {
				go conn.Close()
			}
		}
		for a, cand := range t.pool {
			if !cand.connected && !cand.dialing && c.refuses(a) {
				delete(t.pool, a)
			}
		}
		t.mu.Unlock()
	}
}

// tickLoop drives the torrents: rate limits four times a second, and once
// a second each torrent's upkeep: rates, snubbing, choking, connecting,
// metadata, hashes and peer exchange.
func (c *Client) tickLoop() {
	defer c.wg.Done()
	const step = 250 * time.Millisecond
	tk := time.NewTicker(step)
	defer tk.Stop()
	last := time.Now()
	n := 0
	for {
		select {
		case <-c.ctx.Done():
			return
		case now := <-tk.C:
			dt := now.Sub(last)
			c.up.refill(dt)
			c.down.refill(dt)
			last = now
			n++
			second := n%4 == 0
			for _, t := range c.Torrents() {
				t.upLim.refill(dt)
				t.downLim.refill(dt)
				if second {
					t.tick(now, 4*step)
				} else if t.rateLimited() {
					t.tickLimits()
				}
			}
		}
	}
}

// tickLimits restarts what the rate limits held back.
func (t *Torrent) tickLimits() {
	t.mu.Lock()
	var pump []*peerConn
	down := t.c.down.limited() || t.downLim.limited()
	for _, pc := range t.peers {
		if down {
			t.fillRequestsLocked(pc)
		}
		if len(pc.upq) > 0 {
			pump = append(pump, pc)
		}
	}
	t.mu.Unlock()
	for _, pc := range pump {
		t.pump(pc)
	}
}

// earlyClose is a dialed connection that closed before its dialer
// recorded it.
type earlyClose struct {
	err error
	at  time.Time
	// joined: the connection joined the torrent as a peer before it
	// closed; handled: OnClose put its candidate back already; seed: the
	// peer had every piece.
	joined, handled, seed bool
}

func (t *Torrent) tick(now time.Time, dt time.Duration) {
	t.mu.Lock()
	t.downRate.tick(dt)
	t.upRate.tick(dt)
	var pump []*peerConn
	for _, pc := range t.peers {
		pc.down.tick(dt)
		pc.up.tick(dt)
		if len(pc.upq) > 0 {
			pump = append(pump, pc)
		}
	}
	if !t.running() {
		t.mu.Unlock()
		return
	}
	for c, e := range t.early {
		if now.Sub(e.at) > time.Minute {
			delete(t.early, c)
		}
	}
	t.tickMetadataLocked(now)
	for _, pc := range t.peers {
		if len(pc.pending) > 0 && now.Sub(pc.lastBlock) > snubTimeout {
			// Snubbed: its requests go to others.
			pc.snubbed = true
			for r := range pc.pending {
				t.releaseRequest(r)
				_ = pc.c.Cancel(r)
			}
			clear(pc.pending)
			pc.lastBlock = now
			t.releaseOwnedLocked(pc)
		}
		if t.info == nil {
			t.requestMetadataLocked(pc)
		} else {
			t.updateInterestLocked(pc)
			t.fillRequestsLocked(pc)
		}
		t.sendPexLocked(pc, now)
	}
	if t.info != nil {
		t.requestHashesLocked()
	}
	t.connectPeersLocked(now)
	t.startWebSeedsLocked(now)
	if now.Sub(t.lastChoke) >= 10*time.Second {
		t.rechokeLocked(now)
	}
	t.checkSeedLimitsLocked(now)
	t.mu.Unlock()
	for _, pc := range pump {
		t.pump(pc)
	}
}

// rechokeLocked is the choking algorithm, every ten seconds: the
// interested peers this side downloads from fastest (uploads to fastest,
// when seeding) get the upload slots, tit for tat, and one more peer gets
// the optimistic unchoke, which moves every thirty seconds, so that new
// peers get a start and better ones are found; new peers are three times
// as likely to get it.
func (t *Torrent) rechokeLocked(now time.Time) {
	t.lastChoke = now
	seeding := t.info != nil && t.missing == 0
	var cands []*peerConn
	for _, pc := range t.peers {
		if !pc.closed && pc.c.PeerInterested() {
			cands = append(cands, pc)
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		if seeding {
			return a.up.perSec > b.up.perSec
		}
		if a.snubbed != b.snubbed {
			return !a.snubbed
		}
		if a.down.perSec != b.down.perSec {
			return a.down.perSec > b.down.perSec
		}
		return a.up.perSec > b.up.perSec
	})
	keep := map[*peerConn]bool{}
	for i := 0; i < len(cands) && i < t.uploadSlotsLocked(); i++ {
		keep[cands[i]] = true
	}
	opt := t.optimistic
	if opt == nil || opt.closed || !opt.c.PeerInterested() || now.Sub(t.optimisticAt) >= 30*time.Second || keep[opt] {
		var pool []*peerConn
		for _, pc := range cands {
			if keep[pc] {
				continue
			}
			pool = append(pool, pc)
			if now.Sub(pc.since) < 2*time.Minute {
				pool = append(pool, pc, pc)
			}
		}
		opt = nil
		if len(pool) > 0 {
			opt = pool[t.rng.IntN(len(pool))]
		}
		t.optimistic, t.optimisticAt = opt, now
	}
	if opt != nil {
		keep[opt] = true
	}
	for _, pc := range t.peers {
		choking := pc.c.AmChoking()
		switch {
		case keep[pc] && choking:
			t.unchokeLocked(pc, now)
		case !keep[pc] && !choking:
			t.chokeLocked(pc)
		}
	}
}

// checkSeedLimitsLocked pauses a torrent that has seeded enough.
func (t *Torrent) checkSeedLimitsLocked(now time.Time) {
	if t.info == nil || t.missing > 0 || t.seedStart.IsZero() {
		return
	}
	seedRatio, seedTime := t.seedLimitsLocked()
	ratio := seedRatio > 0 && float64(t.uploaded.Load()) >= seedRatio*float64(t.info.TotalLength())
	long := seedTime > 0 && now.Sub(t.seedStart) >= seedTime
	if ratio || long {
		t.pauseLocked(StatePaused)
		t.c.emit(Event{Type: EventSeedLimit, Torrent: t})
	}
}

func resolveAddrPort(s string) (netip.AddrPort, error) {
	if ap, err := netip.ParseAddrPort(s); err == nil {
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()), nil
	}
	a, err := net.ResolveTCPAddr("tcp", s)
	if err != nil {
		return netip.AddrPort{}, err
	}
	ap := a.AddrPort()
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()), nil
}
