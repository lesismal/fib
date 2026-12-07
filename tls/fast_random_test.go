package tls

import (
	"bytes"
	"crypto/rand"
	stdtls "crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// shortRecordConn writes each plaintext handshake record it is given, those
// before its ChangeCipherSpec, as records of at most size bytes of body, as a
// client may cut its ClientHello.
type shortRecordConn struct {
	net.Conn
	size    int
	changed bool
}

func (c *shortRecordConn) Write(p []byte) (int, error) {
	var out []byte
	for rest := p; len(rest) > 0; {
		if len(rest) < recordHeaderLen {
			out = append(out, rest...)
			break
		}
		n := recordHeaderLen + int(binary.BigEndian.Uint16(rest[3:5]))
		if rest[0] == recordTypeChangeCipherSpec {
			c.changed = true
		}
		if n > len(rest) || rest[0] != recordTypeHandshake || c.changed {
			out = append(out, rest[:min(n, len(rest))]...)
			rest = rest[min(n, len(rest)):]
			continue
		}
		for body := rest[recordHeaderLen:n]; len(body) > 0; {
			k := min(c.size, len(body))
			out = append(out, rest[0], rest[1], rest[2], byte(k>>8), byte(k))
			out = append(out, body[:k]...)
			body = body[k:]
		}
		rest = rest[n:]
	}
	if _, err := c.Conn.Write(out); err != nil {
		return 0, err
	}
	return len(p), nil
}

// randomHandshake runs a crypto/tls handshake over loopback TCP, each side
// through its wrap, and returns the server's Conn and the errors of both
// sides; unlike covFastHandshake it does not require success.
func randomHandshake(t *testing.T, serverConfig, clientConfig *stdtls.Config, wrapServer, wrapClient func(net.Conn) net.Conn) (server *stdtls.Conn, serverErr, clientErr error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	clientRaw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	var serverRaw net.Conn
	select {
	case serverRaw = <-accepted:
	case <-time.After(10 * time.Second):
		t.Fatal("accept timed out")
	}
	if serverRaw == nil {
		t.Fatal("accept failed")
	}
	t.Cleanup(func() { clientRaw.Close(); serverRaw.Close() })
	_ = clientRaw.SetDeadline(time.Now().Add(10 * time.Second))
	_ = serverRaw.SetDeadline(time.Now().Add(10 * time.Second))
	server = stdtls.Server(wrapServer(serverRaw), serverConfig)
	client := stdtls.Client(wrapClient(clientRaw), clientConfig)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); serverErr = server.Handshake() }()
	clientErr = client.Handshake()
	if clientErr != nil {
		// The server may still wait for the client's next flight.
		clientRaw.Close()
	}
	wg.Wait()
	return server, serverErr, clientErr
}

// A client that reuses another connection's client random, seen on the
// wire, and cuts its ClientHello into records too short to hold the random
// whole, must not have its key log lines taken for the other connection's:
// that connection would leave crypto/tls under keys the attacker knows.
// Whether the attacker's connection is filed under the random or not (as it
// was not before hellos were put back together across records, and is not
// where crypto/tls logs under an encrypted ClientHello's inner random), the
// victim's capture keeps its own secrets, is marked, and is not taken over.
func TestFastReusedClientRandom(t *testing.T) {
	for _, version := range []uint16{stdtls.VersionTLS12, stdtls.VersionTLS13} {
		for _, filed := range []bool{true, false} {
			name := stdtls.VersionName(version) + "/attacker unfiled"
			if filed {
				name = stdtls.VersionName(version) + "/attacker filed"
			}
			t.Run(name, func(t *testing.T) {
				serverConfig, clientConfig := suiteConfigs(t, version, 0)
				fast, reg := fastConfig(serverConfig, false)

				victim := &capture{reg: reg}
				victimServer, _, _ := covFastHandshake(t, fast, clientConfig, func(conn net.Conn) net.Conn {
					return &covFastRecConn{Conn: conn, c: victim}
				})
				want := logged13
				if version != stdtls.VersionTLS13 {
					want = loggedMaster
				}
				if !victim.registered || victim.logged != want || victim.conflict {
					t.Fatalf("victim: registered %v, logged %b, conflict %v", victim.registered, victim.logged, victim.conflict)
				}
				before := [][]byte{
					bytes.Clone(victim.clientHandshake), bytes.Clone(victim.serverHandshake),
					bytes.Clone(victim.clientSecret), bytes.Clone(victim.serverSecret), bytes.Clone(victim.master),
				}

				attackerConfig := clientConfig.Clone()
				attackerConfig.Rand = io.MultiReader(bytes.NewReader(victim.random[:]), rand.Reader)
				attacker := &capture{reg: reg}
				wrapServer := func(conn net.Conn) net.Conn { return conn }
				if filed {
					wrapServer = func(conn net.Conn) net.Conn { return &covFastRecConn{Conn: conn, c: attacker} }
				}
				_, serverErr, clientErr := randomHandshake(t, fast, attackerConfig, wrapServer, func(conn net.Conn) net.Conn {
					return &shortRecordConn{Conn: conn, size: 30}
				})
				if serverErr != nil || clientErr != nil {
					t.Fatalf("attacker's handshake: server %v, client %v", serverErr, clientErr)
				}
				if filed {
					if !attacker.registered || attacker.random != victim.random || !attacker.conflict {
						t.Fatalf("attacker: registered %v, random %x, conflict %v", attacker.registered, attacker.random, attacker.conflict)
					}
				}

				victim.mu.Lock()
				after := [][]byte{victim.clientHandshake, victim.serverHandshake, victim.clientSecret, victim.serverSecret, victim.master}
				conflict := victim.conflict
				victim.mu.Unlock()
				for i := range before {
					if !bytes.Equal(before[i], after[i]) {
						t.Fatalf("the victim's secret %d was overwritten", i)
					}
				}
				if !conflict {
					t.Fatal("the victim's capture is not marked")
				}
				l := &layer{conn: victimServer, capture: victim}
				if l.takeOver() || l.conn != victimServer || l.rx != nil {
					t.Fatal("the victim was taken over")
				}
				if filed {
					attacker.release()
				}
				if len(reg.m) != 0 {
					t.Fatalf("%d registrations left", len(reg.m))
				}
			})
		}
	}
}

// A TLS 1.3 connection is taken over only under keys its own handshake
// records authenticate under: secrets from another connection, all of them,
// the handshake secrets, or the traffic secrets where a session ticket went
// under them, are refused, while its own are taken. (Without a ticket the
// traffic secrets have no record to prove them; a line logged twice for
// them, see TestFastReusedClientRandom, is what refuses another's.)
func TestFastTakeOverChecksKeys13(t *testing.T) {
	serverConfig, clientConfig := suiteConfigs(t, stdtls.VersionTLS13, 0)
	// A client with a session cache is sent a ticket in the server's first
	// flight, under the server's traffic secret.
	clientConfig.ClientSessionCache = stdtls.NewLRUClientSessionCache(1)
	handshake := func() (*stdtls.Conn, *capture) {
		fast, reg := fastConfig(serverConfig, false)
		c := &capture{reg: reg}
		server, _, _ := covFastHandshake(t, fast, clientConfig, func(conn net.Conn) net.Conn {
			return &covFastRecConn{Conn: conn, c: c}
		})
		if !c.registered || c.logged != logged13 || c.conflict {
			t.Fatalf("registered %v, logged %b, conflict %v", c.registered, c.logged, c.conflict)
		}
		return server, c
	}
	victimServer, victim := handshake()
	_, other := handshake()
	defer other.release()

	forged := func(clientHS, serverHS, clientTraffic, serverTraffic []byte) *capture {
		return &capture{
			random: victim.random, written: bytes.Clone(victim.written), read: bytes.Clone(victim.read),
			clientHandshake: clientHS, serverHandshake: serverHS,
			clientSecret: clientTraffic, serverSecret: serverTraffic, logged: logged13,
		}
	}
	for name, c := range map[string]*capture{
		"another connection's secrets":           forged(other.clientHandshake, other.serverHandshake, other.clientSecret, other.serverSecret),
		"another connection's traffic secrets":   forged(victim.clientHandshake, victim.serverHandshake, other.clientSecret, other.serverSecret),
		"another connection's handshake secrets": forged(other.clientHandshake, other.serverHandshake, victim.clientSecret, victim.serverSecret),
		"a handshake secret missing": func() *capture {
			c := forged(victim.clientHandshake, victim.serverHandshake, victim.clientSecret, victim.serverSecret)
			c.logged &^= loggedClientHandshake
			return c
		}(),
	} {
		l := &layer{conn: victimServer, capture: c}
		if l.takeOver() || l.conn != victimServer || l.rx != nil {
			t.Fatalf("taken over with %s", name)
		}
	}

	// A record cut short is not accounted for either.
	hs, err := newKeys13(mustSuite(t, victimServer), mustSuite(t, victimServer).hash, victim.serverHandshake)
	if err != nil {
		t.Fatal(err)
	}
	traffic, err := newKeys13(mustSuite(t, victimServer), mustSuite(t, victimServer).hash, victim.serverSecret)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := sealedCount13(victim.written, hs, traffic); !ok || n == 0 {
		t.Fatalf("the server's own records: %d under the traffic keys, ok %v", n, ok)
	}
	if _, ok := sealedCount13(victim.written[:len(victim.written)-1], hs, traffic); ok {
		t.Fatal("a stream cut short accounted for")
	}
	if _, ok := sealedCount13(victim.written[:len(victim.written)-1][:3], hs, traffic); ok {
		t.Fatal("a header cut short accounted for")
	}
	if _, ok := sealedCount13(nil, hs, traffic); ok {
		t.Fatal("a stream without a record under the handshake keys accounted for")
	}

	l := &layer{conn: victimServer, capture: victim}
	if !l.takeOver() || l.conn != nil {
		t.Fatal("not taken over with its own secrets")
	}
}

func mustSuite(t *testing.T, conn *stdtls.Conn) suite {
	t.Helper()
	state := conn.ConnectionState()
	s, ok := lookupSuite(state.Version, state.CipherSuite)
	if !ok {
		t.Fatalf("%x %x: not a record layer suite", state.Version, state.CipherSuite)
	}
	return s
}

// A hello is found however it is cut into records, with other records
// between them, once enough of it has arrived; a stream whose first message
// is not the hello sought gives none, and a HelloRetryRequest is passed over
// even when it is cut too.
func TestHelloRandomAcrossRecords(t *testing.T) {
	var random [32]byte
	for i := range random {
		random[i] = byte(i + 1)
	}
	hello := func(hsType byte, random [32]byte) []byte {
		return append(append([]byte{hsType, 0, 0, 40, 3, 3}, random[:]...), 0, 0, 0, 0, 0, 0)
	}
	cut := func(messages []byte, size int) []byte {
		var stream []byte
		for i := 0; len(messages) > 0; i++ {
			if i == 1 {
				// A warning alert, which crypto/tls passes over.
				stream = append(stream, recordTypeAlert, 3, 3, 0, 2, 1, 0)
			}
			k := min(size, len(messages))
			stream = append(stream, recordTypeHandshake, 3, 1, byte(k>>8), byte(k))
			stream = append(stream, messages[:k]...)
			messages = messages[k:]
		}
		return stream
	}
	for _, size := range []int{1, 5, 30, 37, 38, 100} {
		stream := cut(hello(1, random), size)
		if got, ok := helloRandom(stream, 1); !ok || got != random {
			t.Fatalf("records of %d: %x %v", size, got, ok)
		}
		found := false
		for n := 0; n < len(stream); n++ {
			got, ok := helloRandom(stream[:n], 1)
			if ok && got != random {
				t.Fatalf("records of %d, %d bytes: %x", size, n, got)
			}
			if found && !ok {
				t.Fatalf("records of %d: lost again at %d bytes", size, n)
			}
			found = found || ok
		}
		if _, ok := helloRandom(stream, 2); ok {
			t.Fatalf("records of %d: a ServerHello found in a ClientHello", size)
		}

		retry := cut(append(hello(2, helloRetryRandom), hello(2, random)...), size)
		if got, ok := helloRandom(retry, 2); !ok || got != random {
			t.Fatalf("retry in records of %d: %x %v", size, got, ok)
		}
		if _, ok := helloRandom(cut(hello(2, helloRetryRandom), size), 2); ok {
			t.Fatalf("records of %d: a HelloRetryRequest's random taken", size)
		}
	}
}
