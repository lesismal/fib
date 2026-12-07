package tlstest

import (
	"crypto/ecdsa"
	"crypto/mldsa"
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"
)

// handshake runs crypto/tls over a pipe with the configs and returns the
// client's view of the connection.
func handshake(t *testing.T, server, client *tls.Config) tls.ConnectionState {
	t.Helper()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	deadline := time.Now().Add(10 * time.Second)
	_ = a.SetDeadline(deadline)
	_ = b.SetDeadline(deadline)
	done := make(chan error, 1)
	go func() {
		s := tls.Server(a, server)
		err := s.Handshake()
		if err == nil {
			_, err = s.Write([]byte("ok"))
		}
		done <- err
	}()
	c := tls.Client(b, client)
	got := make([]byte, 2)
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "ok" {
		t.Fatalf("client read %q, %v", got, err)
	}
	if err := <-done; err != nil {
		t.Fatalf("server: %v", err)
	}
	return c.ConnectionState()
}

// The configs a call returns make a handshake with each other, and each call
// returns fresh ones around the same certificate.
func TestConfigs(t *testing.T) {
	server, client, err := Configs()
	if err != nil {
		t.Fatal(err)
	}
	server2, client2, err := Configs()
	if err != nil {
		t.Fatal(err)
	}
	if server == server2 || client == client2 {
		t.Fatal("a call returned the configs of another")
	}
	if !server.Certificates[0].Leaf.Equal(server2.Certificates[0].Leaf) {
		t.Fatal("the calls returned different certificates")
	}
	if _, ok := server.Certificates[0].Leaf.PublicKey.(*ecdsa.PublicKey); !ok {
		t.Fatal("Configs' key is not ECDSA")
	}
	handshake(t, server, client)
}

// Each kind of key gets its own certificate, of that kind, that a handshake
// is made with; the ML-DSA ones in TLS 1.3 only.
func TestConfigsFor(t *testing.T) {
	ecdsaServer, _, err := Configs()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		kind Key
		name string
		mldsa.Parameters
	}{
		{MLDSA44, "ML-DSA-44", mldsa.MLDSA44()},
		{MLDSA65, "ML-DSA-65", mldsa.MLDSA65()},
		{MLDSA87, "ML-DSA-87", mldsa.MLDSA87()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.kind.String() != tc.name {
				t.Fatalf("String() = %q", tc.kind.String())
			}
			server, client, err := ConfigsFor(tc.kind)
			if err != nil {
				t.Fatal(err)
			}
			leaf := server.Certificates[0].Leaf
			pub, ok := leaf.PublicKey.(*mldsa.PublicKey)
			if !ok || pub.Parameters() != tc.Parameters {
				t.Fatalf("the certificate's key is %T", leaf.PublicKey)
			}
			if leaf.Equal(ecdsaServer.Certificates[0].Leaf) {
				t.Fatal("the same certificate as Configs'")
			}
			server2, _, err := ConfigsFor(tc.kind)
			if err != nil || !server2.Certificates[0].Leaf.Equal(leaf) {
				t.Fatalf("a second call: another certificate, %v", err)
			}
			if server.MinVersion != tls.VersionTLS13 || client.MinVersion != tls.VersionTLS13 {
				t.Fatal("the configs allow TLS 1.2")
			}
			if state := handshake(t, server, client); state.Version != tls.VersionTLS13 {
				t.Fatalf("version %#04x", state.Version)
			}
		})
	}
	if ECDSAP256.String() != "ECDSA-P256" || Key(99).String() != "Key(99)" {
		t.Fatal("String")
	}
	for _, k := range []Key{-1, keys, 99} {
		if _, _, err := ConfigsFor(k); err == nil {
			t.Fatalf("ConfigsFor(%v) did not fail", k)
		}
	}
}
