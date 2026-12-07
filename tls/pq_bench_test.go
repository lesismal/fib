//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package tls

import (
	"crypto/rand"
	stdtls "crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
)

// The post-quantum benchmarks: what the ML-KEM hybrid groups and ML-DSA
// certificates cost against the classical ones, in whole handshakes and in
// the key shares and signatures alone, with the bytes they put on the wire.

// pqGroups are the key exchange groups compared, classical and hybrid.
var pqGroups = []struct {
	name string
	id   stdtls.CurveID
}{
	{"X25519", stdtls.X25519},
	{"X25519MLKEM768", stdtls.X25519MLKEM768},
	{"P256", stdtls.CurveP256},
	{"SecP256r1MLKEM768", stdtls.SecP256r1MLKEM768},
	{"SecP384r1MLKEM1024", stdtls.SecP384r1MLKEM1024},
}

// pqCerts are the certificate keys compared, with the TLS 1.3 signature
// scheme each signs its CertificateVerify with.
var pqCerts = []struct {
	kind   string
	scheme uint16
}{
	{"ecdsa-p256", 0x0403},
	{"ed25519", 0x0807},
	{"rsa", 0x0804},
	{"mldsa-44", sigMLDSA44},
	{"mldsa-65", sigMLDSA65},
	{"mldsa-87", sigMLDSA87},
}

// caOfKind is newTestCA with a key of kind, so that a chain is all of one
// kind: the client then verifies the CA's signature with that kind too.
func caOfKind(b *testing.B, kind string) *testCA {
	key := keyOf(b, kind)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial.Add(1)),
		Subject:               pkix.Name{CommonName: "bench CA " + kind},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		b.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testCA{cert: cert, key: key, pool: pool}
}

// countingConn counts the bytes a client writes and reads.
type countingConn struct {
	net.Conn
	wrote, read *atomic.Int64
}

func (c countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.wrote.Add(int64(n))
	return n, err
}

func (c countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read.Add(int64(n))
	return n, err
}

// serverHandshakes runs full handshakes of a crypto/tls client against the
// fib server at addr, in parallel, and reports the bytes each sends.
func serverHandshakes(b *testing.B, addr string, client *stdtls.Config) {
	var wrote, read atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		one := make([]byte, 1)
		for pb.Next() {
			raw, err := net.Dial("tcp", addr)
			if err != nil {
				b.Error(err)
				return
			}
			// A reset rather than a FIN leaves no TIME_WAIT behind.
			_ = raw.(*net.TCPConn).SetLinger(0)
			conn := stdtls.Client(countingConn{raw, &wrote, &read}, client)
			_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
			if _, err = conn.Write(one); err == nil {
				_, err = io.ReadFull(conn, one)
			}
			conn.Close()
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(wrote.Load())/float64(b.N), "client-B/op")
	b.ReportMetric(float64(read.Load())/float64(b.N), "server-B/op")
}

// BenchmarkPQServerHandshake measures full TLS 1.3 handshakes against a fib
// server's state machine, a crypto/tls client connecting, having a byte
// echoed and closing: by group with an ECDSA P-256 certificate, and by
// certificate (a chain of one kind) with X25519MLKEM768. The clients are in
// this process, so their work is in the figures too; they are relative.
func BenchmarkPQServerHandshake(b *testing.B) {
	ecdsa := caOfKind(b, "ecdsa-p256")
	ecdsaCert := ecdsa.issue(b, "ecdsa-p256", "bench.test", false)
	run := func(b *testing.B, cert stdtls.Certificate, pool *x509.CertPool, group stdtls.CurveID) {
		_, addr := startEchoServer(b, fib.DefaultConfig(), NewServer(&stdtls.Config{Certificates: []stdtls.Certificate{cert}}, echoHandler()))
		serverHandshakes(b, addr, &stdtls.Config{RootCAs: pool, ServerName: "bench.test", SessionTicketsDisabled: true,
			MinVersion: stdtls.VersionTLS13, CurvePreferences: []stdtls.CurveID{group}})
	}
	for _, g := range pqGroups {
		b.Run("group="+g.name, func(b *testing.B) { run(b, ecdsaCert, ecdsa.pool, g.id) })
	}
	for _, c := range pqCerts {
		ca := caOfKind(b, c.kind)
		cert := ca.issue(b, c.kind, "bench.test", false)
		b.Run("cert="+c.kind, func(b *testing.B) { run(b, cert, ca.pool, stdtls.X25519MLKEM768) })
	}
}

// BenchmarkPQClientHandshake measures full TLS 1.3 handshakes of fib's client
// state machine against a fib server, by group, with an ECDSA P-256
// certificate: "serial" is one at a time, the latency of a handshake;
// "parallel" has GOMAXPROCS in flight. Both ends are in this process.
func BenchmarkPQClientHandshake(b *testing.B) {
	ca := caOfKind(b, "ecdsa-p256")
	_, addr := startEchoServer(b, fib.DefaultConfig(), NewServer(&stdtls.Config{Certificates: []stdtls.Certificate{ca.issue(b, "ecdsa-p256", "bench.test", false)}}, echoHandler()))
	client, _ := startEchoServer(b, fib.DefaultConfig(), nil)
	handshake := func(b *testing.B, config *stdtls.Config) {
		e := &echoOnce{done: make(chan error, 2)}
		err := Dial(client, "tcp", addr, 10*time.Second, config, e, func(c *fib.Connection, err error) {
			if err == nil {
				_ = c.Send([]byte{1})
			}
		})
		if err == nil {
			err = <-e.done
		}
		if err != nil {
			b.Error(err)
		}
	}
	for _, g := range pqGroups {
		config := &stdtls.Config{RootCAs: ca.pool, ServerName: "bench.test", SessionTicketsDisabled: true,
			MinVersion: stdtls.VersionTLS13, CurvePreferences: []stdtls.CurveID{g.id}}
		b.Run("group="+g.name+"/serial", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				handshake(b, config)
			}
		})
		b.Run("group="+g.name+"/parallel", func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					handshake(b, config)
				}
			})
		})
	}
}

// BenchmarkPQKeyShare measures each group's key share work alone: the
// client's key and share ("client-keygen"), the server's answer to it
// ("server-share", an ECDH key and an encapsulation for a hybrid), and the
// client's shared secret from the server's share ("client-secret"), with
// the bytes of each share.
func BenchmarkPQKeyShare(b *testing.B) {
	for _, g := range pqGroups {
		group := groupOf(g.id)
		b.Run(g.name+"/client-keygen", func(b *testing.B) {
			b.ReportAllocs()
			var n int
			for i := 0; i < b.N; i++ {
				k, err := newClientKey(group, rand.Reader, false)
				if err != nil {
					b.Fatal(err)
				}
				n = len(k.share())
			}
			b.ReportMetric(float64(n), "share-B")
		})
		key, err := newClientKey(group, rand.Reader, false)
		if err != nil {
			b.Fatal(err)
		}
		share := key.share()
		b.Run(g.name+"/server-share", func(b *testing.B) {
			b.ReportAllocs()
			var n int
			for i := 0; i < b.N; i++ {
				_, s, herr := serverShare(group, rand.Reader, share, nil)
				if herr != nil {
					b.Fatal(herr)
				}
				n = len(s)
			}
			b.ReportMetric(float64(n), "share-B")
		})
		_, answer, herr := serverShare(group, rand.Reader, share, nil)
		if herr != nil {
			b.Fatal(herr)
		}
		b.Run(g.name+"/client-secret", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := key.sharedSecret(g.id, answer); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkPQSignature measures a CertificateVerify's signature alone, by
// key: the server signing it and the client verifying it, with its bytes.
func BenchmarkPQSignature(b *testing.B) {
	signed := certificateVerifyContent(true, make([]byte, 32))
	for _, c := range pqCerts {
		key := keyOf(b, c.kind)
		b.Run(c.kind+"/sign", func(b *testing.B) {
			b.ReportAllocs()
			var n int
			for i := 0; i < b.N; i++ {
				sig, err := signHandshake(key, c.scheme, rand.Reader, signed)
				if err != nil {
					b.Fatal(err)
				}
				n = len(sig)
			}
			b.ReportMetric(float64(n), "sig-B")
		})
		sig, err := signHandshake(key, c.scheme, rand.Reader, signed)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(c.kind+"/verify", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if herr := verify13(c.scheme, key.Public(), signed, sig, "server"); herr != nil {
					b.Fatal(herr)
				}
			}
		})
	}
}
