package tls

import (
	"bufio"
	"bytes"
	"crypto/ecdh"
	"crypto/rand"
	stdtls "crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"net"
	"sync"
	"testing"
)

// covECHConfig is an ECHConfig (draft-ietf-tls-esni-22 section 4) of an
// X25519 key, HKDF-SHA256 and AES-128-GCM, for public name.
func covECHConfig(pub []byte, name string) []byte {
	var c []byte
	c = append(c, 1)                             // config_id
	c = binary.BigEndian.AppendUint16(c, 0x0020) // DHKEM(X25519, HKDF-SHA256)
	c = binary.BigEndian.AppendUint16(c, uint16(len(pub)))
	c = append(c, pub...)
	c = binary.BigEndian.AppendUint16(c, 4)      // one cipher suite
	c = binary.BigEndian.AppendUint16(c, 0x0001) // HKDF-SHA256
	c = binary.BigEndian.AppendUint16(c, 0x0001) // AES-128-GCM
	c = append(c, 32)                            // maximum_name_length
	c = append(c, byte(len(name)))
	c = append(c, name...)
	c = binary.BigEndian.AppendUint16(c, 0)           // no extensions
	out := binary.BigEndian.AppendUint16(nil, 0xfe0d) // version
	out = binary.BigEndian.AppendUint16(out, uint16(len(c)))
	return append(out, c...)
}

// covKeyLog keeps the secrets of the NSS key log lines crypto/tls writes
// for one connection, and the client random it names them by.
type covKeyLog struct {
	mu      sync.Mutex
	random  []byte
	secrets map[string][]byte
}

func (k *covKeyLog) Write(p []byte) (int, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	s := bufio.NewScanner(bytes.NewReader(p))
	for s.Scan() {
		f := bytes.Fields(s.Bytes())
		if len(f) != 3 {
			continue
		}
		random, err1 := hex.DecodeString(string(f[1]))
		secret, err2 := hex.DecodeString(string(f[2]))
		if err1 != nil || err2 != nil {
			continue
		}
		k.random = random
		k.secrets[string(f[0])] = secret
	}
	return len(p), nil
}

// A connection that accepted Encrypted Client Hello stays with crypto/tls,
// even with every secret of its handshake at hand: crypto/tls logs them under
// the inner ClientHello's random, not the outer one the connection was filed
// under, so the lines cannot be told to be this connection's.
func TestCovFastTakeOverRefusesECH(t *testing.T) {
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	echConfig := covECHConfig(key.PublicKey().Bytes(), "public.example")
	serverConfig, clientConfig := tlsConfigs(t)
	serverConfig.MinVersion = stdtls.VersionTLS13
	serverConfig.EncryptedClientHelloKeys = []stdtls.EncryptedClientHelloKey{{Config: echConfig, PrivateKey: key.Bytes()}}
	keyLog := &covKeyLog{secrets: map[string][]byte{}}
	serverConfig.KeyLogWriter = keyLog
	clientConfig.MinVersion = stdtls.VersionTLS13
	list := binary.BigEndian.AppendUint16(nil, uint16(len(echConfig)))
	clientConfig.EncryptedClientHelloConfigList = append(list, echConfig...)

	c := &capture{reg: &registry{m: make(map[[32]byte]*capture)}}
	server, _, _ := covFastHandshake(t, serverConfig, clientConfig, func(conn net.Conn) net.Conn {
		return &covFastRecConn{Conn: conn, c: c}
	})
	if !server.ConnectionState().ECHAccepted {
		t.Fatal("the handshake did not accept ECH")
	}
	if !c.registered {
		t.Fatal("the connection was not filed under its ClientHello's random")
	}
	keyLog.mu.Lock()
	if bytes.Equal(keyLog.random, c.random[:]) {
		t.Error("crypto/tls logged the keys under the outer ClientHello's random")
	}
	// The connection's own secrets, as if its lines had been found.
	c.clientHandshake = keyLog.secrets["CLIENT_HANDSHAKE_TRAFFIC_SECRET"]
	c.serverHandshake = keyLog.secrets["SERVER_HANDSHAKE_TRAFFIC_SECRET"]
	c.clientSecret = keyLog.secrets["CLIENT_TRAFFIC_SECRET_0"]
	c.serverSecret = keyLog.secrets["SERVER_TRAFFIC_SECRET_0"]
	keyLog.mu.Unlock()
	if c.clientHandshake == nil || c.serverHandshake == nil || c.clientSecret == nil || c.serverSecret == nil {
		t.Fatal("crypto/tls did not log the handshake's secrets")
	}
	c.logged = logged13

	l := &layer{conn: server, capture: c}
	if l.takeOver() || l.conn != server || l.rx != nil || l.tx != nil {
		t.Fatal("a connection that accepted ECH left crypto/tls")
	}
	if l.capture != nil || c.written != nil || c.read != nil {
		t.Fatal("the capture was not released")
	}
}
