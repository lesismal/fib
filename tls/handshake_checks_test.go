//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package tls

import (
	"bytes"
	stdtls "crypto/tls"
	"testing"
)

// A ClientHello's PSK identities past the first maxPSKIdentities are not
// looked at: a ticket offered behind five that are not, with its right
// binder, is not resumed from, while the same ticket offered first is.
func TestS13ResumeLooksAtFewIdentities(t *testing.T) {
	config, pool := ecdsaServer(t)
	keys := newTicketKeys(&stdtls.Config{})
	_, hello := s13Resuming(t, pool, s13Session(t, config, pool, keys, false, nil), false)
	ch, ok := parseClientHello(hello[recordHeaderLen:])
	if !ok || len(ch.psks) != 1 {
		t.Fatalf("parsed %v, %d identities", ok, len(ch.psks))
	}
	resume := func(ch *clientHelloMsg) (bool, *hsError) {
		srv := newSrvHS(config, keys)
		srv.suiteID = stdtls.TLS_AES_128_GCM_SHA256
		srv.suite, _ = srv.suite13(srv.suiteID)
		_, _, _, ok, herr := srv.resume(ch, nil)
		return ok, herr
	}
	if ok, herr := resume(ch); !ok || herr != nil {
		t.Fatalf("the ticket alone: resumed %v, %v", ok, herr)
	}
	behind := *ch
	behind.psks, behind.binders = nil, nil
	for i := range maxPSKIdentities {
		behind.psks = append(behind.psks, clientPSK{identity: []byte{byte(i), 'x'}})
		behind.binders = append(behind.binders, bytes.Repeat([]byte{1}, 32))
	}
	behind.psks = append(behind.psks, ch.psks[0])
	behind.binders = append(behind.binders, ch.binders[0])
	if ok, herr := resume(&behind); ok || herr != nil {
		t.Fatalf("the ticket behind %d others: resumed %v, %v", maxPSKIdentities, ok, herr)
	}
}

// A TLS 1.2 ClientHello with TLS_FALLBACK_SCSV, to a server that has TLS 1.3,
// is a downgrade and answered inappropriate_fallback (RFC 7507); to a server
// whose highest version is TLS 1.2 it is served.
func TestServerRefusesInappropriateFallback(t *testing.T) {
	config, pool := ecdsaServer(t)
	hello := func(scsv bool) []byte {
		cli := newHS(t, pool, func(c *stdtls.Config) { c.MinVersion, c.MaxVersion = stdtls.VersionTLS12, stdtls.VersionTLS12 })
		if scsv {
			cli.suites12 = append(cli.suites12, fallbackSCSV)
		}
		return cli.hello()
	}
	_, _, _, herr := newSrvHS(config, nil).process(hello(true))
	wantAlert(t, "fallback to TLS 1.2", herr, alertInappropriateFallback)
	if _, _, _, herr := newSrvHS(config, nil).process(hello(false)); herr != nil {
		t.Fatalf("TLS 1.2 without the SCSV: %v", herr)
	}
	only12 := config.Clone()
	only12.MaxVersion = stdtls.VersionTLS12
	if _, _, _, herr := newSrvHS(only12, nil).process(hello(true)); herr != nil {
		t.Fatalf("the SCSV to a TLS 1.2 server: %v", herr)
	}
}

// A client whose early data the server accepts checks that the server kept
// the session's cipher suite and ALPN protocol (RFC 8446 section 4.2.10), and
// aborts with illegal_parameter when it did not.
func TestClientChecksAcceptedEarlyData(t *testing.T) {
	config, pool := ecdsaServer(t)
	keys := newTicketKeys(&stdtls.Config{})
	for _, tc := range []struct {
		name  string
		tweak func(*QUICSession)
		alert uint8
	}{
		{"the session's", func(*QUICSession) {}, 0},
		{"another protocol", func(s *QUICSession) { s.alpn = "h2" }, alertIllegalParameter},
		{"another suite", func(s *QUICSession) { s.suite = stdtls.TLS_CHACHA20_POLY1305_SHA256 }, alertIllegalParameter},
	} {
		cache := s13Session(t, config, pool, keys, true, nil)
		session := cache.Get("localhost")
		if session.suite != stdtls.TLS_AES_128_GCM_SHA256 || session.alpn != "" {
			t.Fatalf("session suite %#x, protocol %q", session.suite, session.alpn)
		}
		tc.tweak(session)
		cli, hello := s13Resuming(t, pool, cache, true)
		srv := newSrvHS(config, keys)
		srv.tcpEarly, srv.maxEarly = true, 10
		consumed, out, _, herr := srv.process(hello)
		if herr != nil || consumed != len(hello) || !srv.earlyData {
			t.Fatalf("%s: server consumed %d of %d, early data %v, %v", tc.name, consumed, len(hello), srv.earlyData, herr)
		}
		_, _, _, herr = cli.process(out)
		if tc.alert == 0 {
			if herr != nil || !cli.accepted {
				t.Fatalf("%s: accepted %v, %v", tc.name, cli.accepted, herr)
			}
			continue
		}
		wantAlert(t, tc.name, herr, tc.alert)
	}
}
