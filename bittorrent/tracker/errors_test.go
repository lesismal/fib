//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package tracker

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	stdhttp "net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/bittorrent/metainfo"
	fibhttp "github.com/lesismal/fib/http"
)

// scriptedUDP returns a UDPClient whose Send hands each request to reply,
// and the answer reply returns, if any, straight back to the client, as a
// tracker at the address the request went to.
func scriptedUDP(cfg UDPClientConfig, reply func(c *UDPClient, n int, pkt []byte) ([]byte, error)) *UDPClient {
	var c *UDPClient
	n := 0
	cfg.Send = func(to netip.AddrPort, pkt []byte) error {
		n++
		b, err := reply(c, n, pkt)
		if err != nil {
			return err
		}
		if b != nil {
			c.HandleDatagram(to, b)
		}
		return nil
	}
	c = NewUDPClient(cfg)
	return c
}

func txOf(pkt []byte) uint32     { return binary.BigEndian.Uint32(pkt[12:]) }
func actionOf(pkt []byte) uint32 { return binary.BigEndian.Uint32(pkt[8:]) }

func connectReply(pkt []byte) []byte {
	return binary.BigEndian.AppendUint64(appendUDPReplyHeader(nil, actionConnect, txOf(pkt)), 7)
}

func announceReply(pkt []byte) []byte {
	return append(appendUDPReplyHeader(nil, actionAnnounce, txOf(pkt)), make([]byte, 12)...)
}

const fakeTracker = "udp://127.0.0.1:6969/announce"

func TestUDPClientExchanges(t *testing.T) {
	req := &AnnounceRequest{InfoHash: hashOf("x"), PeerID: peerID(1), Port: 1}
	errSend := errors.New("send failed")

	// A connect reply too short for a connection ID.
	c := scriptedUDP(UDPClientConfig{}, func(_ *UDPClient, _ int, pkt []byte) ([]byte, error) {
		return appendUDPReplyHeader(nil, actionConnect, txOf(pkt)), nil
	})
	if _, err := c.Announce(ctx(t), fakeTracker, req); !errors.Is(err, errShortPacket) {
		t.Errorf("short connect: %v", err)
	}
	_ = c.Close()

	// A connect answered with another action.
	c = scriptedUDP(UDPClientConfig{}, func(_ *UDPClient, _ int, pkt []byte) ([]byte, error) {
		return announceReply(pkt), nil
	})
	if _, err := c.Announce(ctx(t), fakeTracker, req); err == nil {
		t.Error("connect answered as an announce")
	}
	_ = c.Close()

	// An announce answered as a connect: the connection ID is dropped.
	c = scriptedUDP(UDPClientConfig{}, func(_ *UDPClient, _ int, pkt []byte) ([]byte, error) {
		return connectReply(pkt), nil
	})
	if _, err := c.Announce(ctx(t), fakeTracker, req); err == nil {
		t.Error("announce answered as a connect")
	}
	if _, ok := c.connectionID(netip.MustParseAddrPort("127.0.0.1:6969")); ok {
		t.Error("connection ID kept after a wrong answer")
	}
	_ = c.Close()

	// Send fails, for an announce and a scrape.
	c = scriptedUDP(UDPClientConfig{}, func(*UDPClient, int, []byte) ([]byte, error) { return nil, errSend })
	if _, err := c.Announce(ctx(t), fakeTracker, req); !errors.Is(err, errSend) {
		t.Errorf("send error: %v", err)
	}
	if _, err := c.Scrape(ctx(t), fakeTracker, []metainfo.InfoHash{hashOf("x")}); !errors.Is(err, errSend) {
		t.Errorf("scrape send error: %v", err)
	}
	_ = c.Close()

	// Closed while waiting.
	c = scriptedUDP(UDPClientConfig{}, func(c *UDPClient, _ int, _ []byte) ([]byte, error) {
		_ = c.Close()
		return nil, nil
	})
	if _, err := c.Announce(ctx(t), fakeTracker, req); !errors.Is(err, ErrClosed) {
		t.Errorf("closed while waiting: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if _, err := c.Announce(ctx(t), fakeTracker, req); !errors.Is(err, ErrClosed) {
		t.Errorf("announce after Close: %v", err)
	}

	// The connection ID expires while the announce waits: the client
	// connects again.
	c = scriptedUDP(UDPClientConfig{Timeout: 20 * time.Millisecond, Retransmits: 3},
		func(c *UDPClient, n int, pkt []byte) ([]byte, error) {
			switch {
			case actionOf(pkt) == actionConnect:
				return connectReply(pkt), nil
			case n == 2:
				c.mu.Lock()
				for k, v := range c.conns {
					v.expires = time.Now().Add(-time.Second)
					c.conns[k] = v
				}
				c.mu.Unlock()
				return nil, nil
			}
			return announceReply(pkt), nil
		})
	if _, err := c.Announce(ctx(t), fakeTracker, req); err != nil {
		t.Errorf("reconnect after expiry: %v", err)
	}
	_ = c.Close()
}

func TestUDPClientResolve(t *testing.T) {
	errLookup := errors.New("no such host")
	c := NewUDPClient(UDPClientConfig{
		Send:    func(netip.AddrPort, []byte) error { return nil },
		Network: "udp4",
		LookupNetIP: func(context.Context, string, string) ([]netip.Addr, error) {
			return nil, errLookup
		},
	})
	defer c.Close()
	req := &AnnounceRequest{}
	for _, u := range []string{
		"udp://%zz/announce",
		"http://127.0.0.1:1/announce",
		"udp://127.0.0.1/announce",
		"udp://127.0.0.1:0/announce",
		"udp://[::1]:1/announce",
		"udp://tracker.invalid:1/announce",
	} {
		if _, err := c.Announce(ctx(t), u, req); err == nil {
			t.Errorf("%s: announced", u)
		}
		if _, err := c.Scrape(ctx(t), u, nil); err == nil {
			t.Errorf("%s: scraped", u)
		}
	}
	if _, err := c.Announce(ctx(t), "udp://tracker.invalid:1/announce", req); !errors.Is(err, errLookup) {
		t.Errorf("lookup error: %v", err)
	}
}

func TestUDPClientBookkeeping(t *testing.T) {
	c := NewUDPClient(UDPClientConfig{Send: func(netip.AddrPort, []byte) error { return nil }, Retransmits: -1})
	defer c.Close()
	if c.cfg.Retransmits != 0 {
		t.Errorf("Retransmits %d", c.cfg.Retransmits)
	}

	// Too many requests in flight.
	c.mu.Lock()
	for i := range maxPendingUDPTransaction {
		c.pending[uint32(i)] = &udpWait{}
	}
	c.mu.Unlock()
	if _, err := c.register(&udpWait{}); err == nil {
		t.Error("registered past the limit")
	}
	c.mu.Lock()
	clear(c.pending)
	c.mu.Unlock()

	// A full cache of connection IDs drops the expired ones to make room,
	// and takes no more while none has expired.
	addr := func(i int) netip.AddrPort {
		return netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), 1)
	}
	past := time.Now().Add(-time.Second)
	c.mu.Lock()
	for i := range maxCachedConnectionIDs {
		c.conns[addr(i)] = connectionID{id: 1, expires: past}
	}
	c.mu.Unlock()
	c.setConnectionID(addr(5000), 9)
	if id, ok := c.connectionID(addr(5000)); !ok || id != 9 || len(c.conns) != 1 {
		t.Errorf("after cleaning: %d %v %d", id, ok, len(c.conns))
	}
	future := time.Now().Add(time.Hour)
	c.mu.Lock()
	for i := range maxCachedConnectionIDs {
		c.conns[addr(i)] = connectionID{id: 1, expires: future}
	}
	c.mu.Unlock()
	c.setConnectionID(addr(6000), 9)
	if _, ok := c.connectionID(addr(6000)); ok {
		t.Error("cached past the limit")
	}

	if _, err := ListenUDPClient(nil, UDPClientConfig{}); err == nil {
		t.Error("ListenUDPClient(nil)")
	}
}

func TestOwnBindingsErrors(t *testing.T) {
	// A closed client's bindings send nothing.
	c, err := ListenUDPClient(startEngine(t), UDPClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if err := c.own.send(netip.MustParseAddrPort("127.0.0.1:1"), []byte("x")); !errors.Is(err, ErrClosed) {
		t.Errorf("send after Close: %v", err)
	}

	// An engine that has stopped opens no binding.
	cfg := fib.DefaultConfig()
	cfg.LogSettings = false
	e, err := fib.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.Stop()
	c, err = ListenUDPClient(e, UDPClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Announce(ctx(t), fakeTracker, &AnnounceRequest{}); err == nil {
		t.Error("announced through a stopped engine")
	}
}

func TestClientSchemes(t *testing.T) {
	var c Client
	for _, u := range []string{"udp://127.0.0.1:1/announce", "http://127.0.0.1:1/announce", "no scheme"} {
		if _, err := c.Announce(ctx(t), u, &AnnounceRequest{}); !errors.Is(err, ErrScheme) {
			t.Errorf("%s: %v", u, err)
		}
		if _, err := c.Scrape(ctx(t), u, nil); !errors.Is(err, ErrScheme) {
			t.Errorf("%s: %v", u, err)
		}
	}
	if _, _, err := NewTiers(nil).Announce(ctx(t), &c, AnnounceRequest{}); err == nil {
		t.Error("announced without trackers")
	}
}

func TestHTTPClientErrors(t *testing.T) {
	ts := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/big/"):
			_, _ = w.Write(make([]byte, maxHTTPBody+1))
		case strings.HasPrefix(r.URL.Path, "/cut/"):
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, "d8:")
		default:
			w.WriteHeader(418)
		}
	}))
	defer ts.Close()
	e := startEngine(t)
	hc := fibhttp.NewClient(e, fibhttp.DefaultClientConfig())
	defer hc.Close()
	c := NewHTTPClient(hc)
	if _, err := c.Announce(ctx(t), ts.URL+"/big/announce", &AnnounceRequest{}); err == nil {
		t.Error("answer over the limit")
	}
	if _, err := c.Announce(ctx(t), ts.URL+"/cut/announce", &AnnounceRequest{}); err == nil {
		t.Error("cut answer")
	}
	if _, err := c.Scrape(ctx(t), ts.URL+"/teapot/announce", nil); err == nil {
		t.Error("scrape with status 418")
	}
	if _, err := NewHTTPClient(nil).Announce(ctx(t), "http://%zz/announce", &AnnounceRequest{}); err == nil {
		t.Error("announce to an invalid URL")
	}

	// The tracker answers 404 on other paths.
	ev := newEnv(t, ServerConfig{}, "127.0.0.1")
	if _, err := ev.http.get(ctx(t), "http://"+ev.httpAddr.String()+"/other"); err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("other path: %v", err)
	}
}

type failStore struct{ Store }

func (failStore) Announce(StoreAnnounce) (StoreResult, error) { return StoreResult{}, ErrStoreFull }

func TestServerRefusals(t *testing.T) {
	remote := netip.MustParseAddrPort("127.0.0.1:9")
	req := AnnounceRequest{InfoHash: hashOf("srv"), PeerID: peerID(1), Port: 1}

	s := NewServer(ServerConfig{TrustIPParam: true})
	if s.Store() == nil {
		t.Fatal("no store")
	}
	if _, err := s.announce(&announceIn{req: &req, numWant: -1, remote: remote,
		ip: netip.MustParseAddrPort("192.0.2.1:7")}); err != nil {
		t.Fatal(err)
	}
	if body := s.httpScrape(remote, "/scrape", "%zz"); !strings.Contains(string(body), "failure reason") {
		t.Errorf("bad scrape query: %q", body)
	}

	full := NewServer(ServerConfig{Store: failStore{NewMemoryStore(MemoryStoreConfig{})}})
	if _, err := full.announce(&announceIn{req: &req, numWant: -1, remote: remote}); err == nil {
		t.Error("store error lost")
	}

	deny := NewServer(ServerConfig{Authorize: func(*Auth) error { return errors.New("denied") }})
	if body := deny.httpScrape(remote, "/scrape", ""); !strings.Contains(string(body), "denied") {
		t.Errorf("denied scrape: %q", body)
	}
	now := time.Now()
	pkt := appendUDPScrape(nil, deny.connectionID(remote, now.Unix()/60), 5, []metainfo.InfoHash{hashOf("srv")})
	out := deny.serveUDP(nil, remote, pkt, now)
	if r, ok := parseUDPReply(out); !ok || r.action != actionError || string(r.body) != "denied" {
		t.Errorf("denied UDP scrape: %q", out)
	}

	if k := passkeyOf("/key/other", ""); k != "" {
		t.Errorf("passkey of another path: %q", k)
	}
	ap := remoteOf(&fibhttp.Context{Request: &stdhttp.Request{RemoteAddr: "[::ffff:192.0.2.1]:5"}})
	if ap != netip.MustParseAddrPort("192.0.2.1:5") {
		t.Errorf("remoteOf %v", ap)
	}
}

func TestCodecEdges(t *testing.T) {
	if u := announceURL("http://h/announce#frag", &AnnounceRequest{}); strings.Contains(u, "#") {
		t.Errorf("fragment kept: %q", u)
	}
	if u := scrapeURL("http://h/scrape", nil); u != "http://h/scrape" {
		t.Errorf("scrape URL %q", u)
	}
	ih := "info_hash=" + strings.Repeat("a", 20)
	pid := "&peer_id=" + strings.Repeat("b", 20)
	for _, q := range []string{ih, ih + pid + "&port=1&numwant=x"} {
		if _, err := parseAnnounceQuery(q); err == nil {
			t.Errorf("%q parsed", q)
		}
	}
	for _, s := range []string{"[fe80::1%25eth0]:1", "junk"} {
		if ap := parseAddrParam(s, 1); ap.IsValid() {
			t.Errorf("%q: %v", s, ap)
		}
	}
	if _, err := ScrapeURL("http://%zz/announce"); err == nil {
		t.Error("ScrapeURL of an invalid URL")
	}

	for _, body := range []string{
		"d14:failure reasoni1ee",
		"d5:peersli1eee",
		"d6:peers6i1ee",
	} {
		if _, err := parseAnnounceResponse([]byte(body)); err == nil {
			t.Errorf("%q parsed", body)
		}
	}
	resp, err := parseAnnounceResponse([]byte("d5:peersld2:ip9:127.0.0.14:porti0eed2:ip3:abc4:porti1eed2:ip7:0.0.0.04:porti1eeee"))
	if err != nil || len(resp.Peers) != 0 {
		t.Errorf("skipped peers: %v %v", resp, err)
	}
	var te *Error
	if _, err := parseScrapeResponse([]byte("d14:failure reason4:nope5:filesi1ee")); !errors.As(err, &te) || te.Reason != "nope" {
		t.Errorf("scrape failure: %v", err)
	}
	if _, err := parseScrapeResponse([]byte("d5:filesi1ee")); err == nil {
		t.Error("scrape files not a dictionary")
	}
	files, err := parseScrapeResponse([]byte("d5:filesd3:abcd8:completei1eeee"))
	if err != nil || len(files) != 0 {
		t.Errorf("short key: %v %v", files, err)
	}

	if _, err := parseUDPRequest(appendUDPHeader(nil, 1, 9, 1)); err == nil {
		t.Error("unknown action parsed")
	}
	if got := parseOptions([]byte{optionURLData, 10, 'a'}); got != "" {
		t.Errorf("option past the end: %q", got)
	}

	if s := peerID(1).String(); len(s) != 40 {
		t.Errorf("PeerID.String %q", s)
	}
	if s := Event(99).String(); s != "unknown" {
		t.Errorf("Event(99) %q", s)
	}
}
