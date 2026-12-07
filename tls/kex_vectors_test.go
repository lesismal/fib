package tls

import (
	"bytes"
	"crypto"
	"crypto/ecdh"
	"crypto/mlkem"
	"crypto/mlkem/mlkemtest"
	stdtls "crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// Known answers for the key exchange groups of kex.go, from Wycheproof's
// vectors (testdata/wycheproof, see its README): the ML-KEM encapsulations
// and decapsulations, with their invalid keys and ciphertexts, and the ECDH
// exchanges over X25519, P-256 and P-384, with their invalid points. What
// they check here is what kex.go adds to crypto/mlkem and crypto/ecdh, which
// Go tests against the same vectors and NIST's ACVP: the layout of each
// group's shares and shared secret, that each part is handed to the right
// primitive, and that every share they refuse fails the handshake with
// illegal_parameter, at the server and at the client.
//
// The layouts below are written out from draft-ietf-tls-ecdhe-mlkem section
// 4.1 and draft-ietf-tls-mlkem, not taken from kex.go: X25519MLKEM768 puts
// ML-KEM first, in the shares and the secret, SecP256r1MLKEM768 and
// SecP384r1MLKEM1024 put ECDH first, and MLKEM1024 has ML-KEM alone.

type wpFile struct {
	TestGroups []struct {
		Tests []wpTest `json:"tests"`
	} `json:"testGroups"`
}

type wpTest struct {
	TcID    int      `json:"tcId"`
	Comment string   `json:"comment"`
	Flags   []string `json:"flags"`
	Result  string   `json:"result"`
	// ML-KEM.
	Seed string `json:"seed"`
	M    string `json:"m"`
	Ek   string `json:"ek"`
	C    string `json:"c"`
	K    string `json:"K"`
	// ECDH.
	Public  string `json:"public"`
	Private string `json:"private"`
	Shared  string `json:"shared"`
}

func (v wpTest) name(file string) string {
	return fmt.Sprintf("%s#%d", file, v.TcID)
}

func wpLoad(t *testing.T, file string) []wpTest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "wycheproof", file))
	if err != nil {
		t.Fatal(err)
	}
	var f wpFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	var out []wpTest
	for _, g := range f.TestGroups {
		out = append(out, g.Tests...)
	}
	if len(out) == 0 {
		t.Fatalf("%s: no tests", file)
	}
	return out
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// layout joins a group's ML-KEM part and ECDH part as the drafts lay them
// out.
func layout(id stdtls.CurveID, kem, ecdhPart []byte) []byte {
	switch id {
	case stdtls.X25519MLKEM768:
		return slices.Concat(kem, ecdhPart)
	case stdtls.MLKEM1024:
		return slices.Clone(kem)
	case stdtls.X25519, stdtls.CurveP256, stdtls.CurveP384:
		return slices.Clone(ecdhPart)
	}
	return slices.Concat(ecdhPart, kem)
}

// encapsulateWith is the shareFix encapsulation with the randomness m.
func encapsulateWith(m []byte) func(crypto.Encapsulator) ([]byte, []byte, error) {
	return func(ek crypto.Encapsulator) ([]byte, []byte, error) {
		switch ek := ek.(type) {
		case *mlkem.EncapsulationKey768:
			return mlkemtest.Encapsulate768(ek, m)
		case *mlkem.EncapsulationKey1024:
			return mlkemtest.Encapsulate1024(ek, m)
		}
		return nil, nil, fmt.Errorf("encapsulation key %T", ek)
	}
}

// ecdhCase is an ECDH exchange that is valid in Wycheproof, for the ECDH
// half of the hybrids while their ML-KEM half is tested: a private key, the
// peer's public key, and what they make.
type ecdhCase struct {
	priv            *ecdh.PrivateKey
	public, private []byte
	shared          []byte
}

// normalECDH is the "normal case" of the curve's Wycheproof file.
func normalECDH(t *testing.T, curve ecdh.Curve, file string) ecdhCase {
	t.Helper()
	for _, v := range wpLoad(t, file) {
		if slices.Contains(v.Flags, "Normal") && v.Result == "valid" {
			priv, err := curve.NewPrivateKey(scalar(t, curve, v.Private))
			if err != nil {
				t.Fatal(err)
			}
			return ecdhCase{priv, unhex(t, v.Public), priv.PublicKey().Bytes(), unhex(t, v.Shared)}
		}
	}
	t.Fatalf("%s: no normal case", file)
	return ecdhCase{}
}

// scalar is a Wycheproof private key as crypto/ecdh takes it: X25519's as it
// is, a NIST curve's as a big-endian integer of the curve's size, which
// Wycheproof writes with a leading zero byte or without its own.
func scalar(t *testing.T, curve ecdh.Curve, s string) []byte {
	t.Helper()
	b := unhex(t, s)
	size := map[ecdh.Curve]int{ecdh.X25519(): 32, ecdh.P256(): 32, ecdh.P384(): 48}[curve]
	if curve == ecdh.X25519() {
		return b
	}
	for len(b) > size && b[0] == 0 {
		b = b[1:]
	}
	if len(b) < size {
		b = append(make([]byte, size-len(b)), b...)
	}
	return b
}

// kemKey is a fixed ML-KEM key pair and encapsulation, for the ML-KEM half of
// the hybrids while their ECDH half is tested.
type kemKey struct {
	dk         crypto.Decapsulator
	ek, ct, ss []byte
}

func fixedKEM(t *testing.T, kem int) kemKey {
	t.Helper()
	seed, m := bytes.Repeat([]byte{7}, mlkem.SeedSize), bytes.Repeat([]byte{9}, 32)
	var k kemKey
	if kem == 768 {
		dk, err := mlkem.NewDecapsulationKey768(seed)
		if err != nil {
			t.Fatal(err)
		}
		k.dk, k.ek = dk, dk.EncapsulationKey().Bytes()
		k.ss, k.ct, err = mlkemtest.Encapsulate768(dk.EncapsulationKey(), m)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	dk, err := mlkem.NewDecapsulationKey1024(seed)
	if err != nil {
		t.Fatal(err)
	}
	k.dk, k.ek = dk, dk.EncapsulationKey().Bytes()
	k.ss, k.ct, err = mlkemtest.Encapsulate1024(dk.EncapsulationKey(), m)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

var ecdhFiles = map[stdtls.CurveID]string{
	stdtls.X25519:    "x25519_test.json",
	stdtls.CurveP256: "ecdh_secp256r1_ecpoint_test.json",
	stdtls.CurveP384: "ecdh_secp384r1_ecpoint_test.json",
}

// The server's share and secret for the ML-KEM encapsulation vectors, each
// key in a share of every group of its parameter set: the ciphertext and key
// Wycheproof gives, laid out with the ECDH half, for a valid one, and
// illegal_parameter for a key that is not one.
func TestWycheproofServerMLKEM(t *testing.T) {
	for file, groups := range map[string][]stdtls.CurveID{
		"mlkem_768_encaps_test.json":  {stdtls.X25519MLKEM768, stdtls.SecP256r1MLKEM768},
		"mlkem_1024_encaps_test.json": {stdtls.SecP384r1MLKEM1024, stdtls.MLKEM1024},
	} {
		vectors := wpLoad(t, file)
		for _, id := range groups {
			g := groupOf(id)
			var e ecdhCase
			if g.ecdh != nil {
				e = normalECDH(t, g.ecdh, ecdhFiles[g.ecdhID])
			}
			valid := 0
			for _, v := range vectors {
				client := layout(id, unhex(t, v.Ek), e.public)
				fix := &shareFix{ecdh: e.priv, encapsulate: encapsulateWith(unhex(t, v.M))}
				secret, share, herr := serverShare(g, nil, client, fix)
				if v.Result != "valid" {
					wantAlert(t, id.String()+" "+v.name(file)+" "+v.Comment, herr, alertIllegalParameter)
					continue
				}
				valid++
				if herr != nil {
					t.Errorf("%v %s: %v", id, v.name(file), herr)
					continue
				}
				if !bytes.Equal(share, layout(id, unhex(t, v.C), e.private)) {
					t.Errorf("%v %s: the server's share is not the ciphertext and key laid out", id, v.name(file))
				}
				if !bytes.Equal(secret, layout(id, unhex(t, v.K), e.shared)) {
					t.Errorf("%v %s: the shared secret is not the two laid out", id, v.name(file))
				}
			}
			if valid == 0 {
				t.Errorf("%v: no valid vector", id)
			}
		}
	}
}

// The client's share and secret for the ML-KEM decapsulation vectors: the
// share has the key the seed makes, and the server's share with the
// vector's ciphertext makes the vector's key, laid out with the ECDH half; a
// ciphertext of the wrong size is refused.
func TestWycheproofClientMLKEM(t *testing.T) {
	for file, groups := range map[string][]stdtls.CurveID{
		"mlkem_768_test.json":  {stdtls.X25519MLKEM768, stdtls.SecP256r1MLKEM768},
		"mlkem_1024_test.json": {stdtls.SecP384r1MLKEM1024, stdtls.MLKEM1024},
	} {
		vectors := wpLoad(t, file)
		for _, id := range groups {
			g := groupOf(id)
			var e ecdhCase
			if g.ecdh != nil {
				e = normalECDH(t, g.ecdh, ecdhFiles[g.ecdhID])
			}
			for _, v := range vectors {
				k := &clientKey{group: g, ecdh: e.priv}
				var err error
				if g.kem == 768 {
					k.kem, err = mlkem.NewDecapsulationKey768(unhex(t, v.Seed))
				} else {
					k.kem, err = mlkem.NewDecapsulationKey1024(unhex(t, v.Seed))
				}
				if err != nil {
					t.Fatalf("%s: a seed kept for its ciphertext does not make a key: %v", v.name(file), err)
				}
				if v.Ek != "" && !bytes.Equal(k.share(), layout(id, unhex(t, v.Ek), e.private)) {
					t.Errorf("%v %s: the client's share is not the key laid out", id, v.name(file))
				}
				secret, err := k.sharedSecret(id, layout(id, unhex(t, v.C), e.public))
				if v.Result != "valid" {
					if err == nil {
						t.Errorf("%v %s (%s): accepted", id, v.name(file), v.Comment)
					}
					continue
				}
				if err != nil {
					t.Errorf("%v %s: %v", id, v.name(file), err)
					continue
				}
				if !bytes.Equal(secret, layout(id, unhex(t, v.K), e.shared)) {
					t.Errorf("%v %s: the shared secret is not the two laid out", id, v.name(file))
				}
			}
		}
	}
}

// The ECDH vectors, at the server and at the client, in each group with that
// curve: alone, and in its hybrid with a fixed ML-KEM half. A valid exchange
// makes Wycheproof's secret, laid out; an invalid point is refused, with
// illegal_parameter at the server; an acceptable one, if taken, makes the
// right secret. The client also takes the hybrid key's ECDH group alone, as
// it does when the server chooses the second share.
func TestWycheproofECDH(t *testing.T) {
	for _, pair := range [][2]stdtls.CurveID{
		{stdtls.X25519, stdtls.X25519MLKEM768},
		{stdtls.CurveP256, stdtls.SecP256r1MLKEM768},
		{stdtls.CurveP384, stdtls.SecP384r1MLKEM1024},
	} {
		file := ecdhFiles[pair[0]]
		vectors := wpLoad(t, file)
		for _, id := range pair {
			g := groupOf(id)
			var kem kemKey
			if g.kem != 0 {
				kem = fixedKEM(t, g.kem)
			}
			checked := 0
			for _, v := range vectors {
				priv, err := g.ecdh.NewPrivateKey(scalar(t, g.ecdh, v.Private))
				if err != nil {
					// A private key out of range is a vector of crypto/ecdh's,
					// not of the share.
					continue
				}
				checked++
				name := id.String() + " " + v.name(file) + " " + v.Comment
				public, shared := unhex(t, v.Public), unhex(t, v.Shared)

				// The server, given the vector's public key in the client's share.
				fix := &shareFix{ecdh: priv, encapsulate: func(crypto.Encapsulator) ([]byte, []byte, error) { return kem.ss, kem.ct, nil }}
				secret, share, herr := serverShare(g, nil, layout(id, kem.ek, public), fix)
				switch {
				case v.Result == "invalid":
					wantAlert(t, "server, "+name, herr, alertIllegalParameter)
				case herr == nil:
					if !bytes.Equal(secret, layout(id, kem.ss, shared)) || !bytes.Equal(share, layout(id, kem.ct, priv.PublicKey().Bytes())) {
						t.Errorf("server, %s: wrong secret or share", name)
					}
				case v.Result == "valid":
					t.Errorf("server, %s: %v", name, herr)
				case herr.alert != alertIllegalParameter:
					t.Errorf("server, %s: alert %d", name, herr.alert)
				}

				// The client, given it in the server's share.
				k := &clientKey{group: g, ecdh: priv, kem: kem.dk}
				if g.kem != 0 {
					k.second = g.ecdhID
				}
				ids := []stdtls.CurveID{id}
				if k.second != 0 {
					ids = append(ids, k.second)
				}
				for _, chosen := range ids {
					peer, want := layout(chosen, kem.ct, public), layout(chosen, kem.ss, shared)
					secret, err := k.sharedSecret(chosen, peer)
					switch {
					case v.Result == "invalid" && err == nil:
						t.Errorf("client, %s, %v chosen: accepted", name, chosen)
					case v.Result == "valid" && err != nil:
						t.Errorf("client, %s, %v chosen: %v", name, chosen, err)
					case err == nil && !bytes.Equal(secret, want):
						t.Errorf("client, %s, %v chosen: wrong secret", name, chosen)
					}
				}
			}
			if checked == 0 {
				t.Errorf("%v: no vector checked", id)
			}
		}
	}
}
