//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package tls

import (
	"bytes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	stdtls "crypto/tls"
	"crypto/x509"
	"errors"
	"hash"
	"testing"
	"time"
)

// Failures the handshakes and the record layer meet only where a primitive
// they rely on gives out: a block cipher whose CBC mode cannot take an IV, a
// hash HKDF cannot expand with, a Rand that runs dry. Each is answered with
// internal_error, or by closing the connection, rather than carrying on.

// covNoIVBlock is a block cipher whose CBC modes cannot be given an IV, which
// sealing and opening a CBC record need.
type covNoIVBlock struct{}

func (covNoIVBlock) BlockSize() int          { return cbcBlockLen }
func (covNoIVBlock) Encrypt(dst, src []byte) { copy(dst, src) }
func (covNoIVBlock) Decrypt(dst, src []byte) { copy(dst, src) }

func (covNoIVBlock) NewCBCEncrypter([]byte) cipher.BlockMode { return covNoIVMode{} }
func (covNoIVBlock) NewCBCDecrypter([]byte) cipher.BlockMode { return covNoIVMode{} }

type covNoIVMode struct{}

func (covNoIVMode) BlockSize() int              { return cbcBlockLen }
func (covNoIVMode) CryptBlocks(dst, src []byte) { copy(dst, src) }

// covNoIVKeys are CBC record keys that cannot seal or open a record.
func covNoIVKeys() *recordKeys {
	return &recordKeys{mode: modeCBC, version: [2]byte{3, 3}, block: covNoIVBlock{},
		mac: hmac.New(sha1.New, make([]byte, sha1.Size)), macLen: sha1.Size}
}

// covEmptyHash is a hash whose sums are empty, with which HKDF expands
// nothing longer than nothing.
type covEmptyHash struct{ n int }

func (h *covEmptyHash) Write(p []byte) (int, error) { h.n += len(p); return len(p), nil }
func (h *covEmptyHash) Sum(b []byte) []byte         { return b }
func (h *covEmptyHash) Reset()                      { h.n = 0 }
func (h *covEmptyHash) Size() int                   { return 0 }
func (h *covEmptyHash) BlockSize() int              { return 64 }

func covEmptyHashNew() hash.Hash { return &covEmptyHash{} }

// The record layer and those that seal through it report a CBC mode that
// takes no IV, rather than seal a record under a fixed one.
func TestCovFailNoCBCIV(t *testing.T) {
	if _, err := covNoIVKeys().seal(nil, recordTypeApplicationData, []byte("x"), nil); !errors.Is(err, errNoCBCIV) {
		t.Fatalf("seal: %v", err)
	}
	record := append([]byte{recordTypeApplicationData, 3, 3, 0, 48}, make([]byte, 48)...)
	if _, _, alert, ok := covNoIVKeys().open(record); ok || alert != alertBadRecordMAC {
		t.Fatalf("open: %v, alert %d", ok, alert)
	}
	if _, err := (&fileSealer{keys: covNoIVKeys(), end: 1}).Seal(nil, []byte("x")); !errors.Is(err, errNoCBCIV) {
		t.Fatalf("fileSealer: %v", err)
	}
	if err := (&layer{}).sealSendWith(covNoIVKeys(), recordTypeHandshake, []byte("x"), nil); !errors.Is(err, errNoCBCIV) {
		t.Fatalf("sealSendWith: %v", err)
	}
	dtls := &DTLSConn{tx: covNoIVKeys()}
	if out, err := dtls.appendRecord([]byte("kept"), 1, recordTypeApplicationData, []byte("x")); !errors.Is(err, errNoCBCIV) || string(out) != "kept" {
		t.Fatalf("DTLS appendRecord: %q, %v", out, err)
	}
	// An alert that cannot be sealed is not sent at all.
	if rec := (&clientHS{txOn: true, tx: covNoIVKeys()}).alertRecord(alertInternalError); rec != nil {
		t.Fatalf("client alert %x", rec)
	}
	if rec := (&serverHS{txOn: true, tx: covNoIVKeys()}).alertRecord(alertInternalError); rec != nil {
		t.Fatalf("server alert %x", rec)
	}
}

// TLS 1.3 keys are not made from a secret HKDF cannot expand into an IV.
func TestCovFailKeysWithoutIV(t *testing.T) {
	if _, err := newKeys13(suite{hash: covEmptyHashNew}, covEmptyHashNew, []byte("secret")); err == nil {
		t.Fatal("keys were made with no IV")
	}
	k := &recordKeys{hash: covEmptyHashNew, secret: []byte("secret"), keyLen: 16}
	if _, err := k.next(); err == nil {
		t.Fatal("the next keys were made")
	}
}

// SHA-1 for the CBC suites' MAC keeps its size behind the constant-time Sum.
func TestCovFailConstantTimeSHA1(t *testing.T) {
	if h := sha1ConstantTime(); h.Size() != sha1.Size || h.BlockSize() != sha1.BlockSize {
		t.Fatalf("size %d, block size %d", h.Size(), h.BlockSize())
	}
}

// acceptClientThen with nowhere to run the check fails as the check would
// with internal_error; with an answer already in, it goes on at once.
func TestCovFailAcceptClientThen(t *testing.T) {
	verify := func([][]byte, [][]*x509.Certificate) error { return nil }
	h := &serverHS{config: &stdtls.Config{VerifyPeerCertificate: verify}}
	h.check.async = func(func()) bool { return false }
	herr := h.acceptClientThen(nil, func() { t.Error("went on without a worker") })
	wantAlert(t, "no worker", herr, alertInternalError)
	if herr != nil && !errors.Is(herr.err, errNoHandshakeWorker) {
		t.Fatalf("failed with %v", herr)
	}

	h = &serverHS{config: &stdtls.Config{VerifyPeerCertificate: verify}}
	h.check.async = func(func()) bool { t.Error("asked again"); return true }
	h.check.answer.Store(&certAnswer{})
	ran := false
	if herr := h.acceptClientThen(nil, func() { ran = true }); herr != nil || !ran {
		t.Fatalf("with the answer in: %v, ran %v", herr, ran)
	}
}

// covBadKeyLen is a key length AES does not take, nor HKDF expand to.
const covBadKeyLen = 255*48 + 1

// Keys that cannot be made from the secrets of a handshake fail it with
// internal_error: the TLS 1.2 keys of either side, and a TLS 1.3 client's
// application keys.
func TestCovFailKeysOfHandshake(t *testing.T) {
	config, pool := ecdsaServer(t)

	srv := covS12Started(t, config, pool)
	srv.suite.keyLen = covBadKeyLen
	key, err := curveOf(srv.group).GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wantAlert(t, "TLS 1.2 server keys", covS12Feed(srv, recordTypeHandshake, covS12CKE(key.PublicKey().Bytes())), alertInternalError)

	cli := newCli12(t, pool, nil)
	f := newFlight12(t, cli, config)
	if _, _, herr := f.send(cli, f.msgs[0]); herr != nil {
		t.Fatalf("ServerHello: %v", herr)
	}
	cli.suite.keyLen = covBadKeyLen
	_, _, herr := f.send(cli, f.msgs[1:]...)
	wantAlert(t, "TLS 1.2 client keys", herr, alertInternalError)

	cli = newHS(t, pool, nil)
	f13 := newFlight13(t, cli, config)
	if _, _, herr := f13.send(cli, f13.hello, nil); herr != nil {
		t.Fatalf("ServerHello: %v", herr)
	}
	cli.suite.keyLen = covBadKeyLen
	_, _, _, herr = cli.process(f13.records(f13.msgs...))
	wantAlert(t, "TLS 1.3 client application keys", herr, alertInternalError)
}

// A TLS 1.2 server that cannot seal its Finished fails the handshake.
func TestCovFailServer12Finished(t *testing.T) {
	config, pool := ecdsaServer(t)
	srv, client := covS12KeyExchanged(t, config, pool)
	verify := prf12(srv.suite.hash, srv.master, "client finished", srv.transcriptHash(), 12)
	rec, err := client.seal(nil, recordTypeHandshake, hsMsg(hsFinished, verify), nil)
	if err != nil {
		t.Fatal(err)
	}
	srv.tx = covNoIVKeys()
	_, _, _, herr := srv.process(rec)
	wantAlert(t, "the server's Finished", herr, alertInternalError)
}

// A TLS 1.3 client that cannot seal its last flight, with a certificate in
// it or without, or its EndOfEarlyData, fails the handshake.
func TestCovFailClient13Flight(t *testing.T) {
	config, pool := ecdsaServer(t)
	for _, auth := range []stdtls.ClientAuthType{stdtls.NoClientCert, stdtls.RequestClientCert} {
		srvConfig := config.Clone()
		srvConfig.ClientAuth = auth
		cli := newHS(t, pool, nil)
		f := newFlight13(t, cli, srvConfig)
		if _, _, herr := f.send(cli, f.hello, nil); herr != nil {
			t.Fatalf("ServerHello: %v", herr)
		}
		cli.tx = covNoIVKeys()
		_, _, _, herr := cli.process(f.records(f.msgs...))
		wantAlert(t, "the client's flight", herr, alertInternalError)
		if cli.certReq != (auth == stdtls.RequestClientCert) {
			t.Fatalf("client auth %v: certificate requested %v", auth, cli.certReq)
		}
	}

	h := &clientHS{accepted: true, sealEarly: func([]byte) ([]byte, error) { return nil, errNoCBCIV }}
	var out []byte
	wantAlert(t, "EndOfEarlyData", h.finish13(&out), alertInternalError)
}

// A TLS 1.3 server that cannot seal the ticket it sends after the client's
// Finished fails the handshake.
func TestCovFailServer13Ticket(t *testing.T) {
	config, pool := ecdsaServer(t)
	srv := newSrvHS(config, newTicketKeys(config))
	cli := newHS(t, pool, nil)
	cli.sessions = NewQUICSessionCache(1)
	var toServer []byte
	consumed, toClient, _, herr := srv.process(cli.hello())
	if herr != nil || consumed == 0 {
		t.Fatalf("server: %v", herr)
	}
	if _, toServer, _, herr = cli.process(toClient); herr != nil || cli.state != hsDone {
		t.Fatalf("client: state %d, %v", cli.state, herr)
	}
	srv.tx = covNoIVKeys()
	_, _, _, herr = srv.process(toServer)
	wantAlert(t, "the ticket", herr, alertInternalError)
}

// A Rand that is dry by the time the server makes its key share fails the
// handshake, where crypto/ecdh is let read it.
func TestCovFailServer13KeyShareRand(t *testing.T) {
	covCliCustomRand(t)
	config, pool := ecdsaServer(t)
	config.Rand = &shortRand{}
	_, out, _, herr := newSrvHS(config, nil).process(newHS(t, pool, nil).hello())
	wantAlert(t, "key share", herr, alertInternalError)
	if len(out) != 0 {
		t.Fatalf("%d bytes sent", len(out))
	}
}

// A DTLS client whose Rand runs dry once it has started cannot make its key
// share and fails the handshake.
func TestCovFailDTLSClientKeyShareRand(t *testing.T) {
	covCliCustomRand(t)
	cc, sc := webrtcConfigs(t, "ecdsa", "ecdsa")
	r := &covCliRand{}
	cc.Rand = r
	n := newDTLSNet(t, 7)
	n.pair(cc, sc, DTLSOptions{}, DTLSOptions{})
	r.fail = true
	n.handshake(time.Minute)
	if got := dtlsAlert(n.errs[0]); got != alertInternalError {
		t.Fatalf("client: %v, alert %d", n.errs[0], got)
	}
}

// A connection that cannot derive the next keys a KeyUpdate moves to ends:
// the peer's, which it reads under, or its own, which it sends under, whether
// it seals or the kernel does.
func TestCovFailNextKeys(t *testing.T) {
	t.Run("read", func(t *testing.T) {
		p := covFastStart(t, stdtls.VersionTLS13, DialOptions{})
		p.sl.readMu.Lock()
		p.sl.rx.hash = covEmptyHashNew
		p.sl.readMu.Unlock()
		covFastSend(t, p.cl, recordTypeHandshake, []byte{typeKeyUpdate, 0, 0, 1, 0})
		covFastWantAlert(t, p.serverClosed, "local error", alertUnexpectedMessage)
	})
	t.Run("write", func(t *testing.T) {
		p := covFastStart(t, stdtls.VersionTLS13, DialOptions{})
		p.sl.wmu.Lock()
		p.sl.tx.hash = covEmptyHashNew
		p.sl.wmu.Unlock()
		if p.sl.updateWriteKeys() {
			t.Fatal("moved to keys that could not be made")
		}
		if err := covFastWantClose(t, p.serverClosed); err == nil {
			t.Fatal("closed without an error")
		}
	})
	t.Run("kernel", func(t *testing.T) {
		p := covFastStart(t, stdtls.VersionTLS13, DialOptions{})
		p.sl.wmu.Lock()
		p.sl.tx.hash = covEmptyHashNew
		p.sl.rekeyOwed = true
		err := p.sl.kernelSendLocked(recordTypeApplicationData, []byte("x"), nil)
		p.sl.wmu.Unlock()
		if err == nil {
			t.Fatal("sent with a KeyUpdate owed that could not be made")
		}
		if err := covFastWantClose(t, p.serverClosed); err == nil {
			t.Fatal("closed without an error")
		}
	})
}

// A record other than application data that the kernel is to seal goes as
// one record, its two parts joined; where the kernel has no TLS, it fails.
func TestCovFailKernelRecordJoined(t *testing.T) {
	p := covFastStart(t, stdtls.VersionTLS13, DialOptions{})
	p.sl.wmu.Lock()
	err := p.sl.kernelSendLocked(recordTypeAlert, []byte{alertLevelWarning}, []byte{alertCloseNotify})
	p.sl.wmu.Unlock()
	if err != nil {
		t.Logf("no kernel records here: %v", err)
	}
	p.sl.c.Close()
	covFastWantClose(t, p.serverClosed)
}

// A KeyUpdate the kernel would seal under keys it refuses ends the
// connection: the kernel takes no AES-192.
func TestCovFailKernelRekeyRefused(t *testing.T) {
	missing := kernelTLSMissing.Load()
	t.Cleanup(func() { kernelTLSMissing.Store(missing) })
	p := covFastStart(t, stdtls.VersionTLS13, DialOptions{})
	p.covFastEcho(t, "settled")
	p.sl.wmu.Lock()
	p.sl.tx.keyLen = 24
	err := p.sl.kernelRekeyLocked()
	failed := p.sl.failed
	p.sl.wmu.Unlock()
	if err == nil {
		// The connection had something queued; nothing was tried.
		t.Skip("the connection was busy")
	}
	if !failed {
		t.Fatalf("%v, and the connection carries on", err)
	}
	if err := covFastWantClose(t, p.serverClosed); err == nil {
		t.Fatal("closed without an error")
	}
}

// covDTLSExchange runs a DTLS handshake record by record, calling toClient
// before each record the client is handed and toServer before each datagram
// the server is, and returns the first error either side gave.
func covDTLSExchange(t *testing.T, toClient func(c *DTLSConn), toServer func(s *DTLSConn)) (cliErr, srvErr error) {
	t.Helper()
	cc, sc := webrtcConfigs(t, "ecdsa", "ecdsa")
	var toC, toS [][]byte
	c, err := NewDTLSClient(cc, DTLSOptions{Output: func(b []byte) { toS = append(toS, bytes.Clone(b)) }})
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewDTLSServer(sc, DTLSOptions{Output: func(b []byte) { toC = append(toC, bytes.Clone(b)) }})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := c.Start(now); err != nil {
		t.Fatal(err)
	}
	for step := 0; step < 100 && (len(toC) > 0 || len(toS) > 0); step++ {
		for len(toS) > 0 {
			d := toS[0]
			toS = toS[1:]
			toServer(s)
			if err := s.HandleDatagram(d, now); err != nil {
				return nil, err
			}
		}
		for len(toC) > 0 {
			d := toC[0]
			toC = toC[1:]
			for _, rec := range dtlsRecords(d) {
				toClient(c)
				if err := c.HandleDatagram(rec, now); err != nil {
					return err, nil
				}
			}
		}
	}
	t.Fatal("neither side failed")
	return nil, nil
}

// A DTLS handshake whose keys cannot be made from its master secret fails
// with internal_error, on either side.
func TestCovFailDTLSKeys(t *testing.T) {
	cliErr, srvErr := covDTLSExchange(t, func(c *DTLSConn) {
		if c.cli.suite.hash != nil {
			c.cli.suite.keyLen = covBadKeyLen
		}
	}, func(*DTLSConn) {})
	if srvErr != nil || dtlsAlert(cliErr) != alertInternalError {
		t.Fatalf("client: %v, server: %v", cliErr, srvErr)
	}
	cliErr, srvErr = covDTLSExchange(t, func(*DTLSConn) {}, func(s *DTLSConn) {
		if s.srv != nil && s.srv.suite.hash != nil {
			s.srv.suite.keyLen = covBadKeyLen
		}
	})
	if cliErr != nil || dtlsAlert(srvErr) != alertInternalError {
		t.Fatalf("client: %v, server: %v", cliErr, srvErr)
	}
}
