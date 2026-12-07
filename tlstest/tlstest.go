// Package tlstest issues throwaway certificates for tests that need TLS.
package tlstest

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"sync"
	"time"
)

// Key names the kind of key a certificate from ConfigsFor is issued for.
type Key int

const (
	// ECDSAP256 is an ECDSA key on P-256, the key Configs uses.
	ECDSAP256 Key = iota
	// MLDSA44 is a post-quantum ML-DSA-44 key (FIPS 204).
	MLDSA44
	// MLDSA65 is a post-quantum ML-DSA-65 key (FIPS 204).
	MLDSA65
	// MLDSA87 is a post-quantum ML-DSA-87 key (FIPS 204).
	MLDSA87
	keys
)

// String returns the key's name, such as "ML-DSA-65".
func (k Key) String() string {
	switch k {
	case ECDSAP256:
		return "ECDSA-P256"
	case MLDSA44:
		return "ML-DSA-44"
	case MLDSA65:
		return "ML-DSA-65"
	case MLDSA87:
		return "ML-DSA-87"
	}
	return fmt.Sprintf("Key(%d)", int(k))
}

type issued struct {
	once sync.Once
	cert tls.Certificate
	pool *x509.CertPool
	err  error
}

var certs [keys]issued

// Configs returns a server config holding a self-signed ECDSA P-256
// certificate for localhost and 127.0.0.1, and a client config that trusts
// it. Each call returns fresh configs around the same certificate.
func Configs() (server, client *tls.Config, err error) {
	return ConfigsFor(ECDSAP256)
}

// ConfigsFor is Configs with a certificate for a key of the given kind. Each
// kind has one certificate, issued on first use and shared by later calls.
//
// TLS 1.2 has no ML-DSA signatures, so the configs for an ML-DSA key set
// MinVersion to TLS 1.3 on both sides: a handshake made with them is a
// post-quantum signed TLS 1.3 handshake, or fails plainly.
func ConfigsFor(kind Key) (server, client *tls.Config, err error) {
	if kind < 0 || kind >= keys {
		return nil, nil, fmt.Errorf("tlstest: unknown key %v", kind)
	}
	c := &certs[kind]
	c.once.Do(func() { c.cert, c.pool, c.err = issue(kind) })
	if c.err != nil {
		return nil, nil, c.err
	}
	server = &tls.Config{Certificates: []tls.Certificate{c.cert}}
	client = &tls.Config{RootCAs: c.pool, ServerName: "localhost"}
	if kind != ECDSAP256 {
		server.MinVersion = tls.VersionTLS13
		client.MinVersion = tls.VersionTLS13
	}
	return server, client, nil
}

func newKey(kind Key) (crypto.Signer, error) {
	switch kind {
	case MLDSA44:
		return mldsa.GenerateKey(mldsa.MLDSA44())
	case MLDSA65:
		return mldsa.GenerateKey(mldsa.MLDSA65())
	case MLDSA87:
		return mldsa.GenerateKey(mldsa.MLDSA87())
	}
	return ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
}

func issue(kind Key) (tls.Certificate, *x509.CertPool, error) {
	key, err := newKey(kind)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "fib test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool, nil
}
