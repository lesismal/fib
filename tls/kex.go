package tls

import (
	"crypto"
	"crypto/ecdh"
	"crypto/mlkem"
	stdtls "crypto/tls"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
)

// The key exchange groups of TLS 1.3 that the handshakes here run themselves:
// ECDHE over X25519, P-256 and P-384, the hybrids of one of those with ML-KEM
// (draft-ietf-tls-ecdhe-mlkem), and ML-KEM-1024 alone
// (draft-ietf-tls-mlkem), with the shares laid out as crypto/tls lays them
// out. TLS 1.2 has the ECDHE groups only; see curveOf.
//
// A hybrid's shared secret is the ML-KEM one and the ECDH one concatenated, so
// the connection stays as safe as the stronger of the two: ECDH against what
// is known today, ML-KEM against a quantum computer that records the
// handshake now to break it later.

// kexGroup is a TLS 1.3 key exchange group.
type kexGroup struct {
	id stdtls.CurveID
	// ecdh is the elliptic curve, and ecdhID its group alone, nil and zero
	// for ML-KEM alone.
	ecdh   ecdh.Curve
	ecdhID stdtls.CurveID
	// ecdhSize is the size of an ECDH public key, and kem the ML-KEM
	// parameter set: 0, 768 or 1024.
	ecdhSize int
	kem      int
	// kemFirst says the ML-KEM part comes first, in the shares and in the
	// shared secret: X25519MLKEM768 has it so, the others the other way round.
	kemFirst bool
}

var (
	groupX25519             = kexGroup{id: stdtls.X25519, ecdh: ecdh.X25519(), ecdhID: stdtls.X25519, ecdhSize: 32}
	groupP256               = kexGroup{id: stdtls.CurveP256, ecdh: ecdh.P256(), ecdhID: stdtls.CurveP256, ecdhSize: 65}
	groupP384               = kexGroup{id: stdtls.CurveP384, ecdh: ecdh.P384(), ecdhID: stdtls.CurveP384, ecdhSize: 97}
	groupX25519MLKEM768     = kexGroup{id: stdtls.X25519MLKEM768, ecdh: ecdh.X25519(), ecdhID: stdtls.X25519, ecdhSize: 32, kem: 768, kemFirst: true}
	groupSecP256r1MLKEM768  = kexGroup{id: stdtls.SecP256r1MLKEM768, ecdh: ecdh.P256(), ecdhID: stdtls.CurveP256, ecdhSize: 65, kem: 768}
	groupSecP384r1MLKEM1024 = kexGroup{id: stdtls.SecP384r1MLKEM1024, ecdh: ecdh.P384(), ecdhID: stdtls.CurveP384, ecdhSize: 97, kem: 1024}
	groupMLKEM1024          = kexGroup{id: stdtls.MLKEM1024, kem: 1024}
)

// groupOf is the TLS 1.3 key exchange group id, or nil if it is not one the
// handshakes here run.
func groupOf(id stdtls.CurveID) *kexGroup {
	switch id {
	case stdtls.X25519:
		return &groupX25519
	case stdtls.CurveP256:
		return &groupP256
	case stdtls.CurveP384:
		return &groupP384
	case stdtls.X25519MLKEM768:
		return &groupX25519MLKEM768
	case stdtls.SecP256r1MLKEM768:
		return &groupSecP256r1MLKEM768
	case stdtls.SecP384r1MLKEM1024:
		return &groupSecP384r1MLKEM1024
	case stdtls.MLKEM1024:
		return &groupMLKEM1024
	}
	return nil
}

// isKEM reports whether id is a group with ML-KEM in it, which TLS 1.2 cannot
// use.
func isKEM(id stdtls.CurveID) bool {
	g := groupOf(id)
	return g != nil && g.kem != 0
}

// defaultGroups are the groups offered and accepted, most preferred first,
// when the Config states no preference: those crypto/tls has by default that
// are run here, in crypto/tls's order. As with crypto/tls, GODEBUG=tlsmlkem=0
// in the environment leaves out every ML-KEM hybrid, and
// GODEBUG=tlssecpmlkem=0 those over P-256 and P-384; crypto/tls also reads
// the //go:debug settings of the main module, which are not seen from here.
func defaultGroups() []stdtls.CurveID {
	mlkemOn, secpOn := true, true
	if env := os.Getenv("GODEBUG"); env != "" {
		for kv := range strings.SplitSeq(env, ",") {
			switch strings.TrimSpace(kv) {
			case "tlsmlkem=0":
				mlkemOn = false
			case "tlsmlkem=1":
				mlkemOn = true
			case "tlssecpmlkem=0":
				secpOn = false
			case "tlssecpmlkem=1":
				secpOn = true
			}
		}
	}
	switch {
	case !mlkemOn:
		return groupsClassic
	case !secpOn:
		return groupsX25519MLKEM
	}
	return groupsAll
}

var (
	groupsClassic     = []stdtls.CurveID{stdtls.X25519, stdtls.CurveP256, stdtls.CurveP384}
	groupsX25519MLKEM = []stdtls.CurveID{stdtls.X25519MLKEM768, stdtls.X25519, stdtls.CurveP256, stdtls.CurveP384}
	groupsAll         = []stdtls.CurveID{stdtls.X25519MLKEM768, stdtls.SecP256r1MLKEM768, stdtls.SecP384r1MLKEM1024,
		stdtls.X25519, stdtls.CurveP256, stdtls.CurveP384}
)

// configGroups are the groups a handshake with config offers or accepts, most
// preferred first: the Config's CurvePreferences that are run here, in its
// order, or defaultGroups. A Config that names only groups the handshakes
// here do not run is left to crypto/tls, so none is never the answer for one
// that comes here.
func configGroups(config *stdtls.Config) []stdtls.CurveID {
	if len(config.CurvePreferences) == 0 {
		return defaultGroups()
	}
	var out []stdtls.CurveID
	for _, id := range config.CurvePreferences {
		if groupOf(id) != nil && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// anyGroup reports whether a Config's CurvePreferences, if it has any, name a
// group the handshakes here run.
func anyGroup(config *stdtls.Config) bool {
	if len(config.CurvePreferences) == 0 {
		return true
	}
	for _, id := range config.CurvePreferences {
		if groupOf(id) != nil {
			return true
		}
	}
	return false
}

// clientKey is the private half of a client's key shares: one for group, and
// for a hybrid whose ECDH group alone is offered too, a second one for that,
// second, made of the same ECDH key (draft-ietf-tls-hybrid-design section
// 3.2), as crypto/tls sends them, so that a server without ML-KEM needs no
// HelloRetryRequest.
type clientKey struct {
	group  *kexGroup
	second stdtls.CurveID
	ecdh   *ecdh.PrivateKey
	kem    crypto.Decapsulator
}

// newClientKey makes the key shares for group, with the second one if second
// says to.
func newClientKey(g *kexGroup, rand io.Reader, second bool) (*clientKey, error) {
	k := &clientKey{group: g}
	if g.ecdh != nil {
		key, err := g.ecdh.GenerateKey(rand)
		if err != nil {
			return nil, err
		}
		k.ecdh = key
		if second && g.kem != 0 {
			k.second = g.ecdhID
		}
	}
	switch g.kem {
	case 768:
		key, err := mlkem.GenerateKey768()
		if err != nil {
			return nil, err
		}
		k.kem = key
	case 1024:
		key, err := mlkem.GenerateKey1024()
		if err != nil {
			return nil, err
		}
		k.kem = key
	}
	return k, nil
}

// share is the key share for group.
func (k *clientKey) share() []byte {
	g := k.group
	switch {
	case g.kem == 0:
		return k.ecdh.PublicKey().Bytes()
	case g.ecdh == nil:
		return k.kem.Encapsulator().Bytes()
	case g.kemFirst:
		return append(k.kem.Encapsulator().Bytes(), k.ecdh.PublicKey().Bytes()...)
	}
	return append(k.ecdh.PublicKey().Bytes(), k.kem.Encapsulator().Bytes()...)
}

// sent reports whether a share for id was sent.
func (k *clientKey) sent(id stdtls.CurveID) bool {
	return id == k.group.id || (k.second != 0 && id == k.second)
}

// sharedSecret is the shared secret the server's share for id, one of the
// two sent, makes.
func (k *clientKey) sharedSecret(id stdtls.CurveID, peer []byte) ([]byte, error) {
	g := k.group
	if id != g.id {
		// The ECDH group alone, of the hybrid's ECDH key.
		return ecdhSecret(g.ecdh, k.ecdh, peer)
	}
	kemSize := ciphertextSize(g.kem)
	if len(peer) != g.ecdhSize*boolInt(g.ecdh != nil)+kemSize {
		return nil, errors.New("tls: invalid server key share length")
	}
	if g.kem == 0 {
		return ecdhSecret(g.ecdh, k.ecdh, peer)
	}
	ct, ecdhPart := peer[g.ecdhSize:], peer[:g.ecdhSize]
	if g.kemFirst {
		ct, ecdhPart = peer[:kemSize], peer[kemSize:]
	}
	kemSecret, err := k.kem.Decapsulate(ct)
	if err != nil {
		return nil, err
	}
	if g.ecdh == nil {
		return kemSecret, nil
	}
	ecdhSecret, err := ecdhSecret(g.ecdh, k.ecdh, ecdhPart)
	if err != nil {
		return nil, err
	}
	if g.kemFirst {
		return append(kemSecret, ecdhSecret...), nil
	}
	return append(ecdhSecret, kemSecret...), nil
}

// shareFix fixes what is random in a server's share, for tests that check it
// against known answers: the ECDH key, and the encapsulation, which
// crypto/mlkem/mlkemtest can run with given randomness. A handshake has none.
type shareFix struct {
	ecdh        *ecdh.PrivateKey
	encapsulate func(crypto.Encapsulator) (secret, ciphertext []byte, err error)
}

// serverShare is the server's side of the key exchange in group g with the
// client's share: the shared secret and the server's own share, or the alert
// to fail the handshake with: illegal_parameter for a share that is not one,
// internal_error for a key that could not be made. fix is nil but in tests.
func serverShare(g *kexGroup, rand io.Reader, client []byte, fix *shareFix) (secret, share []byte, herr *hsError) {
	kemSize := encapsulationKeySize(g.kem)
	if len(client) != g.ecdhSize*boolInt(g.ecdh != nil)+kemSize {
		return nil, nil, fail(alertIllegalParameter, "invalid client key share length")
	}
	ecdhPart, ekPart := client[:g.ecdhSize], client[g.ecdhSize:]
	if g.kemFirst {
		ekPart, ecdhPart = client[:kemSize], client[kemSize:]
	}
	var ecdhSec, ecdhPub []byte
	if g.ecdh != nil {
		peer, err := g.ecdh.NewPublicKey(ecdhPart)
		if err != nil {
			return nil, nil, fail(alertIllegalParameter, "invalid client key share: %v", err)
		}
		var key *ecdh.PrivateKey
		if fix != nil {
			key = fix.ecdh
		} else if key, err = g.ecdh.GenerateKey(rand); err != nil {
			return nil, nil, fail(alertInternalError, "%v", err)
		}
		if ecdhSec, err = key.ECDH(peer); err != nil {
			return nil, nil, fail(alertIllegalParameter, "key exchange failed: %v", err)
		}
		ecdhPub = key.PublicKey().Bytes()
	}
	if g.kem == 0 {
		return ecdhSec, ecdhPub, nil
	}
	var ek crypto.Encapsulator
	var err error
	if g.kem == 768 {
		ek, err = mlkem.NewEncapsulationKey768(ekPart)
	} else {
		ek, err = mlkem.NewEncapsulationKey1024(ekPart)
	}
	if err != nil {
		return nil, nil, fail(alertIllegalParameter, "invalid client key share: %v", err)
	}
	var kemSec, ct []byte
	if fix != nil {
		if kemSec, ct, err = fix.encapsulate(ek); err != nil {
			return nil, nil, fail(alertInternalError, "%v", err)
		}
	} else {
		kemSec, ct = ek.Encapsulate()
	}
	switch {
	case g.ecdh == nil:
		return kemSec, ct, nil
	case g.kemFirst:
		return append(kemSec, ecdhSec...), append(ct, ecdhPub...), nil
	}
	return append(ecdhSec, kemSec...), append(ecdhPub, ct...), nil
}

func ecdhSecret(curve ecdh.Curve, key *ecdh.PrivateKey, peer []byte) ([]byte, error) {
	pub, err := curve.NewPublicKey(peer)
	if err != nil {
		return nil, err
	}
	return key.ECDH(pub)
}

func encapsulationKeySize(kem int) int {
	switch kem {
	case 768:
		return mlkem.EncapsulationKeySize768
	case 1024:
		return mlkem.EncapsulationKeySize1024
	}
	return 0
}

func ciphertextSize(kem int) int {
	switch kem {
	case 768:
		return mlkem.CiphertextSize768
	case 1024:
		return mlkem.CiphertextSize1024
	}
	return 0
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
