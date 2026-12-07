package tls

import (
	"crypto"
	"crypto/mldsa"
	"crypto/rand"
	stdtls "crypto/tls"
	"slices"
	"testing"
)

// ML-DSA certificates (draft-ietf-tls-mldsa) in the handshakes here: a server
// that has one signs with it, a client verifies it and signs with its own,
// against crypto/tls and against each other, over TCP and QUIC; in TLS 1.3
// only, since TLS 1.2 has no ML-DSA; and signatures that are not right are
// refused.

var mldsaKinds = map[string]uint16{"mldsa-44": sigMLDSA44, "mldsa-65": sigMLDSA65, "mldsa-87": sigMLDSA87}

func TestMLDSACertificates(t *testing.T) {
	for kind, scheme := range mldsaKinds {
		cert, pool := issueCert(t, keyOf(t, kind))
		serverConfig := func(configure func(*stdtls.Config)) *stdtls.Config {
			c := &stdtls.Config{Certificates: []stdtls.Certificate{cert}}
			if configure != nil {
				configure(c)
			}
			return c
		}
		t.Run(kind+"/our server", func(t *testing.T) {
			hs := newSrvHS(serverConfig(nil), nil)
			state, clientErr, serverErr := pumpServer(t, hs, clientFor(pool, nil), 4096)
			if clientErr != nil || serverErr != nil || hs.alg != scheme || state.Version != stdtls.VersionTLS13 {
				t.Fatalf("client %v, server %v, scheme %#04x", clientErr, serverErr, hs.alg)
			}
		})
		t.Run(kind+"/our client", func(t *testing.T) {
			hs := newHS(t, pool, nil)
			serverErr, clientErr := pump(t, hs, serverConfig(nil), 4096)
			if serverErr != nil || clientErr != nil {
				t.Fatalf("server %v, client %v", serverErr, clientErr)
			}
			if _, ok := hs.connectionState().PeerCertificates[0].PublicKey.(*mldsa.PublicKey); !ok {
				t.Fatal("the server's key is not ML-DSA")
			}
		})
		t.Run(kind+"/ours together", func(t *testing.T) {
			srv := newSrvHS(serverConfig(nil), nil)
			togetherHS(t, newHS(t, pool, nil), srv)
			if srv.alg != scheme {
				t.Fatalf("scheme %#04x", srv.alg)
			}
		})
		t.Run(kind+"/our client's certificate", func(t *testing.T) {
			own := func(c *stdtls.Config) { c.Certificates = []stdtls.Certificate{cert} }
			ecdsaCert, ecdsaPool := issueCert(t, keyOf(t, "ecdsa-p256"))
			hs := newHS(t, ecdsaPool, own)
			serverErr, clientErr := pump(t, hs, &stdtls.Config{Certificates: []stdtls.Certificate{ecdsaCert}, ClientAuth: stdtls.RequireAnyClientCert}, 4096)
			if serverErr != nil || clientErr != nil {
				t.Fatalf("against crypto/tls: server %v, client %v", serverErr, clientErr)
			}
			srv := newSrvHS(&stdtls.Config{Certificates: []stdtls.Certificate{ecdsaCert}, ClientAuth: stdtls.RequireAnyClientCert}, nil)
			togetherHS(t, newHS(t, ecdsaPool, own), srv)
			if len(srv.peerCerts) != 1 {
				t.Fatal("no client certificate")
			}
			if _, ok := srv.peerCerts[0].PublicKey.(*mldsa.PublicKey); !ok {
				t.Fatal("the client's key is not ML-DSA")
			}
		})
		t.Run(kind+"/QUIC", func(t *testing.T) {
			server := ourServer(t, quicServerConfig(cert, nil))
			cli, srv, err := quicRun(t, stdClient(quicClientConfig(pool, nil)), server, 1200)
			if err != nil {
				t.Fatalf("our server: %v", err)
			}
			quicCheck(t, cli, srv)
			if server.server == nil || server.server.alg != scheme {
				t.Fatal("our server did not sign with ML-DSA itself")
			}
			cli, srv, err = quicRun(t, ourClient(t, quicClientConfig(pool, nil)), stdServer(quicServerConfig(cert, nil)), 1200)
			if err != nil {
				t.Fatalf("our client: %v", err)
			}
			quicCheck(t, cli, srv)
		})
	}
}

// TLS 1.2 has no ML-DSA: a client that offers it alone lists none, one that
// offers both versions lists them, and a server whose only certificate is
// ML-DSA leaves a TLS 1.2 client to crypto/tls, which refuses it too.
func TestMLDSATLS12(t *testing.T) {
	cert, pool := issueCert(t, keyOf(t, "mldsa-65"))
	offered := func(min, max uint16) []uint16 {
		t.Helper()
		hs, err := newClientHS(&stdtls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: min, MaxVersion: max})
		if err != nil {
			t.Fatal(err)
		}
		ch, ok := parseClientHello(hs.hello()[recordHeaderLen:])
		if !ok {
			t.Fatal("the hello does not parse")
		}
		return ch.sigAlgs
	}
	for _, tc := range []struct {
		name     string
		min, max uint16
		want     bool
	}{
		{"TLS 1.2 alone", stdtls.VersionTLS12, stdtls.VersionTLS12, false},
		{"both", stdtls.VersionTLS12, stdtls.VersionTLS13, true},
		{"TLS 1.3 alone", stdtls.VersionTLS13, stdtls.VersionTLS13, true},
	} {
		algs := offered(tc.min, tc.max)
		for _, s := range []uint16{sigMLDSA44, sigMLDSA65, sigMLDSA87} {
			if slices.Contains(algs, s) != tc.want {
				t.Errorf("%s: %#04x offered %v, want %v", tc.name, s, !tc.want, tc.want)
			}
		}
	}
	hello := helloOf(t, pool, func(c *stdtls.Config) { c.MinVersion, c.MaxVersion = stdtls.VersionTLS12, stdtls.VersionTLS12 }, nil)
	if got := newSrvHS(&stdtls.Config{Certificates: []stdtls.Certificate{cert}}, nil).peek(hello); got != peekFallback {
		t.Fatalf("a TLS 1.2 hello to a server with only an ML-DSA certificate: %d, want fallback", got)
	}
	if len(signatureSchemes(cert.PrivateKey.(crypto.Signer).Public(), true)) != 0 {
		t.Fatal("ML-DSA signs in TLS 1.2")
	}
}

// A CertificateVerify signed by another parameter set's scheme, by a key of
// another type, with a context string, or not at all is refused.
func TestMLDSARefusesBadSignatures(t *testing.T) {
	key := keyOf(t, "mldsa-65").(*mldsa.PrivateKey)
	signed := certificateVerifyContent(true, make([]byte, 32))
	good, err := signHandshake(key, sigMLDSA65, rand.Reader, signed)
	if err != nil {
		t.Fatal(err)
	}
	if herr := verify13(sigMLDSA65, key.Public(), signed, good, "server"); herr != nil {
		t.Fatalf("a good signature: %v", herr)
	}
	withContext, err := key.Sign(nil, signed, &mldsa.Options{Context: "TLS"})
	if err != nil {
		t.Fatal(err)
	}
	tampered := slices.Clone(good)
	tampered[10] ^= 1
	for _, tc := range []struct {
		name      string
		alg       uint16
		pub       crypto.PublicKey
		signature []byte
		alert     uint8
	}{
		{"tampered", sigMLDSA65, key.Public(), tampered, alertDecryptError},
		{"truncated", sigMLDSA65, key.Public(), good[:len(good)-1], alertDecryptError},
		{"with a context string", sigMLDSA65, key.Public(), withContext, alertDecryptError},
		{"another parameter set's scheme", sigMLDSA44, key.Public(), good, alertIllegalParameter},
		{"a key of another type", sigMLDSA65, keyOf(t, "ecdsa-p256").Public(), good, alertIllegalParameter},
	} {
		wantAlert(t, tc.name, verify13(tc.alg, tc.pub, signed, tc.signature, "server"), tc.alert)
	}
}
