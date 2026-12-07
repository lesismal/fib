package tls

import (
	"bytes"
	"crypto/mlkem"
	stdtls "crypto/tls"
	"errors"
	"slices"
	"testing"
)

// The post-quantum key exchange groups, ML-KEM hybrids and ML-KEM alone, in
// the handshakes here: against crypto/tls, which has them all, both ways, and
// against each other; what is offered by default; and shares that are not
// what they should be.

var kexGroupsAll = []stdtls.CurveID{
	stdtls.X25519MLKEM768, stdtls.SecP256r1MLKEM768, stdtls.SecP384r1MLKEM1024, stdtls.MLKEM1024,
	stdtls.X25519, stdtls.CurveP256, stdtls.CurveP384,
}

// togetherHS runs a handshake of our client against our server in memory, and
// fails the test if it does not complete.
func togetherHS(t *testing.T, cli *clientHS, srv *serverHS) {
	t.Helper()
	toServer, toClient := cli.hello(), []byte(nil)
	var inServer, inClient []byte
	for step := 0; step < 100 && (srv.state != srvDone || cli.state != hsDone); step++ {
		inServer = append(inServer, toServer...)
		toServer = nil
		consumed, out, _, herr := srv.process(inServer)
		if herr != nil {
			t.Fatalf("server: %v", herr)
		}
		inServer = inServer[consumed:]
		toClient = append(toClient, out...)
		inClient = append(inClient, toClient...)
		toClient = nil
		consumed, out, _, herr = cli.process(inClient)
		if herr != nil {
			t.Fatalf("client: %v", herr)
		}
		inClient = inClient[consumed:]
		toServer = append(toServer, out...)
	}
	if srv.state != srvDone || cli.state != hsDone {
		t.Fatalf("server state %d, client state %d", srv.state, cli.state)
	}
	record, err := cli.tx.seal(nil, recordTypeApplicationData, []byte("ping"), nil)
	if err != nil {
		t.Fatal(err)
	}
	rx, _ := srv.recordKeys()
	if _, plain, _, ok := rx.open(record); !ok || string(plain) != "ping" {
		t.Fatalf("server read %q", plain)
	}
}

// Each group, named alone on both sides, is agreed on with crypto/tls as
// client and as server, and with ourselves, without a HelloRetryRequest, and
// ConnectionState reports it.
func TestKeyExchangeGroups(t *testing.T) {
	cert, pool := issueCert(t, keyOf(t, "ecdsa-p256"))
	for _, id := range kexGroupsAll {
		only := func(c *stdtls.Config) { c.CurvePreferences = []stdtls.CurveID{id} }
		t.Run(id.String()+"/our client", func(t *testing.T) {
			hs := newHS(t, pool, only)
			serverErr, clientErr := pump(t, hs, &stdtls.Config{Certificates: []stdtls.Certificate{cert}, CurvePreferences: []stdtls.CurveID{id}}, 4096)
			if serverErr != nil || clientErr != nil {
				t.Fatalf("server %v, client %v", serverErr, clientErr)
			}
			if hs.retried || hs.group != id || hs.connectionState().CurveID != id {
				t.Fatalf("retried %v, group %v, state %v", hs.retried, hs.group, hs.connectionState().CurveID)
			}
		})
		t.Run(id.String()+"/our server", func(t *testing.T) {
			hs := newSrvHS(&stdtls.Config{Certificates: []stdtls.Certificate{cert}, CurvePreferences: []stdtls.CurveID{id}}, nil)
			state, clientErr, serverErr := pumpServer(t, hs, clientFor(pool, only), 100)
			if clientErr != nil || serverErr != nil {
				t.Fatalf("client %v, server %v", clientErr, serverErr)
			}
			if hs.retried || state.CurveID != id || hs.connectionState().CurveID != id {
				t.Fatalf("retried %v, client saw %v, server %v", hs.retried, state.CurveID, hs.connectionState().CurveID)
			}
		})
		t.Run(id.String()+"/ours together", func(t *testing.T) {
			cli := newHS(t, pool, only)
			srv := newSrvHS(&stdtls.Config{Certificates: []stdtls.Certificate{cert}, CurvePreferences: []stdtls.CurveID{id}}, nil)
			togetherHS(t, cli, srv)
			if cli.group != id || srv.group != id {
				t.Fatalf("client %v, server %v", cli.group, srv.group)
			}
		})
	}
}

// With no preference stated, the handshakes here agree on X25519MLKEM768 with
// crypto/tls and with each other, in one round trip, as crypto/tls does with
// itself.
func TestKeyExchangeDefaultIsPostQuantum(t *testing.T) {
	cert, pool := issueCert(t, keyOf(t, "ecdsa-p256"))
	serverConfig := &stdtls.Config{Certificates: []stdtls.Certificate{cert}}
	t.Run("our client", func(t *testing.T) {
		hs := newHS(t, pool, nil)
		serverErr, clientErr := pump(t, hs, serverConfig, 4096)
		if serverErr != nil || clientErr != nil || hs.retried || hs.group != stdtls.X25519MLKEM768 {
			t.Fatalf("server %v, client %v, retried %v, group %v", serverErr, clientErr, hs.retried, hs.group)
		}
	})
	t.Run("our server", func(t *testing.T) {
		hs := newSrvHS(serverConfig, nil)
		state, clientErr, serverErr := pumpServer(t, hs, clientFor(pool, nil), 4096)
		if clientErr != nil || serverErr != nil || hs.retried || state.CurveID != stdtls.X25519MLKEM768 {
			t.Fatalf("client %v, server %v, retried %v, group %v", clientErr, serverErr, hs.retried, state.CurveID)
		}
	})
	t.Run("ours together", func(t *testing.T) {
		cli, srv := newHS(t, pool, nil), newSrvHS(serverConfig, nil)
		togetherHS(t, cli, srv)
		if cli.retried || cli.group != stdtls.X25519MLKEM768 || srv.connectionState().CurveID != stdtls.X25519MLKEM768 {
			t.Fatalf("retried %v, client %v, server %v", cli.retried, cli.group, srv.group)
		}
	})
}

// A client's first ClientHello has the hybrid's share and, made of the same
// X25519 key, one for X25519 alone, so that a server without ML-KEM answers
// it without a HelloRetryRequest; a client that offers no X25519 alone sends
// the hybrid's share only.
func TestKeyExchangeClientShares(t *testing.T) {
	_, pool := issueCert(t, keyOf(t, "ecdsa-p256"))
	shares := func(hs *clientHS) []keyShare {
		t.Helper()
		ch, ok := parseClientHello(hs.hello()[recordHeaderLen:])
		if !ok {
			t.Fatal("the hello does not parse")
		}
		return ch.shares
	}
	got := shares(newHS(t, pool, nil))
	if len(got) != 2 || got[0].group != stdtls.X25519MLKEM768 || got[1].group != stdtls.X25519 {
		t.Fatalf("shares %v", got)
	}
	if len(got[0].data) != mlkem.EncapsulationKeySize768+32 || !bytes.Equal(got[0].data[mlkem.EncapsulationKeySize768:], got[1].data) {
		t.Fatalf("the hybrid's share is %d bytes, or its X25519 key is not the other share's", len(got[0].data))
	}
	got = shares(newHS(t, pool, func(c *stdtls.Config) {
		c.CurvePreferences = []stdtls.CurveID{stdtls.SecP256r1MLKEM768, stdtls.CurveP256}
	}))
	if len(got) != 2 || got[1].group != stdtls.CurveP256 || len(got[0].data) != 65+mlkem.EncapsulationKeySize768 ||
		!bytes.Equal(got[0].data[:65], got[1].data) {
		t.Fatalf("P-256 shares %v", got)
	}
	got = shares(newHS(t, pool, func(c *stdtls.Config) { c.CurvePreferences = []stdtls.CurveID{stdtls.X25519MLKEM768, stdtls.CurveP256} }))
	if len(got) != 1 || got[0].group != stdtls.X25519MLKEM768 {
		t.Fatalf("shares %v", got)
	}
}

// A server that prefers the classical group of the two shares, or has no
// ML-KEM, takes the second share; one that wants a hybrid the client offered
// no share for asks for it with a HelloRetryRequest.
func TestKeyExchangeServerChoices(t *testing.T) {
	cert, pool := issueCert(t, keyOf(t, "ecdsa-p256"))
	for _, tc := range []struct {
		name            string
		client, server  []stdtls.CurveID
		want            stdtls.CurveID
		retried         bool
		againstCryptoTL bool
	}{
		{"server without ML-KEM", nil, []stdtls.CurveID{stdtls.X25519}, stdtls.X25519, false, true},
		{"server prefers X25519", nil, []stdtls.CurveID{stdtls.X25519, stdtls.X25519MLKEM768}, stdtls.X25519, false, false},
		{"server wants a hybrid not shared", []stdtls.CurveID{stdtls.X25519, stdtls.SecP384r1MLKEM1024},
			[]stdtls.CurveID{stdtls.SecP384r1MLKEM1024}, stdtls.SecP384r1MLKEM1024, true, true},
		{"server wants P-256 of a P-256 hybrid", []stdtls.CurveID{stdtls.SecP256r1MLKEM768, stdtls.CurveP256},
			[]stdtls.CurveID{stdtls.CurveP256}, stdtls.CurveP256, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefs := func(c *stdtls.Config) { c.CurvePreferences = tc.client }
			serverConfig := &stdtls.Config{Certificates: []stdtls.Certificate{cert}, CurvePreferences: tc.server}
			cli, srv := newHS(t, pool, prefs), newSrvHS(serverConfig, nil)
			togetherHS(t, cli, srv)
			if cli.group != tc.want || srv.group != tc.want || cli.retried != tc.retried {
				t.Fatalf("client %v, server %v, retried %v", cli.group, srv.group, cli.retried)
			}
			if !tc.againstCryptoTL {
				return
			}
			cli = newHS(t, pool, prefs)
			if serverErr, clientErr := pump(t, cli, serverConfig, 4096); serverErr != nil || clientErr != nil ||
				cli.group != tc.want || cli.retried != tc.retried {
				t.Fatalf("against crypto/tls: server %v, client %v, group %v, retried %v", serverErr, clientErr, cli.group, cli.retried)
			}
		})
	}
}

// TLS 1.2 has no ML-KEM: a client that offers no TLS 1.3 offers no hybrid, a
// TLS 1.2 handshake of a server that prefers one uses the ECDHE group after
// it, and one that has only hybrids leaves a TLS 1.2 client to crypto/tls.
func TestKeyExchangeTLS12(t *testing.T) {
	cert, pool := issueCert(t, keyOf(t, "ecdsa-p256"))
	cli, err := newClientHS(&stdtls.Config{RootCAs: pool, ServerName: "localhost", MaxVersion: stdtls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(cli.groups, isKEM) || cli.key.kem != nil {
		t.Fatalf("a TLS 1.2 client offers %v", cli.groups)
	}
	serverConfig := &stdtls.Config{Certificates: []stdtls.Certificate{cert}, CurvePreferences: []stdtls.CurveID{stdtls.X25519MLKEM768, stdtls.CurveP256}}
	hs := newSrvHS(serverConfig, nil)
	state, clientErr, serverErr := pumpServer(t, hs, &stdtls.Config{RootCAs: pool, ServerName: "localhost", MaxVersion: stdtls.VersionTLS12}, 4096)
	if clientErr != nil || serverErr != nil || state.Version != stdtls.VersionTLS12 || state.CurveID != stdtls.CurveP256 || hs.connectionState().CurveID != stdtls.CurveP256 {
		t.Fatalf("client %v, server %v, version %x, group %v", clientErr, serverErr, state.Version, state.CurveID)
	}
	onlyHybrid := &stdtls.Config{Certificates: []stdtls.Certificate{cert}, CurvePreferences: []stdtls.CurveID{stdtls.X25519MLKEM768}}
	hello := helloOf(t, pool, func(c *stdtls.Config) { c.MinVersion, c.MaxVersion = stdtls.VersionTLS12, stdtls.VersionTLS12 }, nil)
	if got := newSrvHS(onlyHybrid, nil).peek(hello); got != peekFallback {
		t.Fatalf("a TLS 1.2 hello to a server with only a hybrid: %d, want fallback", got)
	}
	if nativeClient(&stdtls.Config{MaxVersion: stdtls.VersionTLS12, CurvePreferences: []stdtls.CurveID{stdtls.X25519MLKEM768}}) {
		t.Fatal("a TLS 1.2 client with only a hybrid is run here")
	}
}

// DTLS 1.2 offers no hybrid, and a Config with nothing else is refused.
func TestKeyExchangeDTLS(t *testing.T) {
	out := func([]byte) {}
	c, err := NewDTLSClient(&stdtls.Config{InsecureSkipVerify: true}, DTLSOptions{Output: out})
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(c.cli.groups, isKEM) || len(c.cli.groups) == 0 {
		t.Fatalf("DTLS offers %v", c.cli.groups)
	}
	_, err = NewDTLSClient(&stdtls.Config{InsecureSkipVerify: true, CurvePreferences: []stdtls.CurveID{stdtls.X25519MLKEM768}}, DTLSOptions{Output: out})
	if !errors.Is(err, ErrDTLSConfig) {
		t.Fatalf("a DTLS client with only a hybrid: %v", err)
	}
}

// The groups offered by default follow GODEBUG's tlsmlkem and tlssecpmlkem,
// as crypto/tls's do.
func TestKeyExchangeGODEBUG(t *testing.T) {
	for _, tc := range []struct {
		env  string
		want []stdtls.CurveID
	}{
		{"", groupsAll},
		{"tlsmlkem=0", groupsClassic},
		{"http2client=0,tlsmlkem=0", groupsClassic},
		{"tlssecpmlkem=0", groupsX25519MLKEM},
		{"tlsmlkem=0,tlsmlkem=1", groupsAll},
		{"tlssecpmlkem=0,tlssecpmlkem=1", groupsAll},
	} {
		t.Setenv("GODEBUG", tc.env)
		if got := defaultGroups(); !slices.Equal(got, tc.want) {
			t.Errorf("GODEBUG=%q: %v, want %v", tc.env, got, tc.want)
		}
	}
}

// A Config that names only hybrids is run here; one that names a hybrid among
// groups it lacks offers the ones it has.
func TestKeyExchangeQualification(t *testing.T) {
	cert, _ := issueCert(t, keyOf(t, "ecdsa-p256"))
	only := []stdtls.CurveID{stdtls.X25519MLKEM768}
	if !nativeClient(&stdtls.Config{CurvePreferences: only}) ||
		!nativeServer(&stdtls.Config{Certificates: []stdtls.Certificate{cert}, CurvePreferences: only}) ||
		!nativeQUICClient(&stdtls.Config{ServerName: "a", CurvePreferences: only}) {
		t.Fatal("a Config with a hybrid alone is left to crypto/tls")
	}
	got := configGroups(&stdtls.Config{CurvePreferences: []stdtls.CurveID{stdtls.CurveP521, stdtls.MLKEM1024, stdtls.X25519, stdtls.MLKEM1024}})
	if !slices.Equal(got, []stdtls.CurveID{stdtls.MLKEM1024, stdtls.X25519}) {
		t.Fatalf("groups %v", got)
	}
}

// A share of the wrong length, or an ML-KEM key or ciphertext that is not
// one, fails the handshake with illegal_parameter, at the server and at the
// client.
func TestKeyExchangeRefusesBadShares(t *testing.T) {
	config, pool := ecdsaServer(t)
	cli := newHS(t, pool, nil)
	hybrid := bytes.Clone(cli.key.share())
	bad := bytes.Clone(hybrid)
	// Coefficients of 0xfff are past q, which ML-KEM refuses in a key.
	for i := range 384 {
		bad[i] = 0xff
	}
	base := s13Hello(t).with(extSupportedGroups, u16s(uint16(stdtls.X25519MLKEM768)))
	for _, tc := range []struct {
		name  string
		share []byte
	}{
		{"short", hybrid[:len(hybrid)-1]},
		{"long", append(bytes.Clone(hybrid), 0)},
		{"an ML-KEM key out of range", bad},
		{"an X25519 key of low order", append(hybrid[:mlkem.EncapsulationKeySize768:mlkem.EncapsulationKeySize768], make([]byte, 32)...)},
	} {
		_, _, _, herr := newSrvHS(config, nil).process(base.with(extKeyShare, s13KeyShare(stdtls.X25519MLKEM768, tc.share)).record())
		wantAlert(t, "server, "+tc.name, herr, alertIllegalParameter)
	}

	keyShareExt := func(group stdtls.CurveID, share []byte) []byte {
		var b builder
		b.u16(uint16(group))
		b.vec16(func(b *builder) { b.raw(share) })
		return b.b
	}
	for _, tc := range []struct {
		name string
		edit func([]byte) []byte
	}{
		{"short", func(s []byte) []byte { return s[:len(s)-1] }},
		{"long", func(s []byte) []byte { return append(s, 0) }},
		{"an X25519 key of low order", func(s []byte) []byte {
			clear(s[mlkem.CiphertextSize768:])
			return s
		}},
	} {
		cli := newHS(t, pool, nil)
		f := newFlight13(t, cli, config)
		fields := parseHelloFields(f.hello)
		share := keyShareFor(t, fields)
		_, _, herr := f.send(cli, fields.with(extKeyShare, keyShareExt(stdtls.X25519MLKEM768, tc.edit(bytes.Clone(share)))).bytes(), nil)
		wantAlert(t, "client, "+tc.name, herr, alertIllegalParameter)
	}
}

// keyShareFor is the share in the key_share extension of a ServerHello.
func keyShareFor(t *testing.T, f helloFields) []byte {
	t.Helper()
	for _, e := range f.exts {
		if e.typ == extKeyShare {
			r := newReader(e.data)
			r.u16()
			return r.vec16()
		}
	}
	t.Fatal("no key_share in the ServerHello")
	return nil
}
