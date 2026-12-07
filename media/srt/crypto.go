package srt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/sha1"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"io"
	"net/netip"
	"sync"
	"time"
)

// The keying material message (section 3.2.2 and section 6.1): a fixed
// header, the salt and the wrapped stream encrypting keys.
const (
	kmHeaderSize = 16
	kmSaltSize   = 16
	kmSign       = 0x2029
	// kmCipherCTR is AES-CTR, the only cipher of SRT before 1.5.2's
	// AES-GCM, which this package does not offer.
	kmCipherCTR = 2
	// kmSE is the stream encapsulation of SRT itself.
	kmSE = 2
	// pbkdf2Iter is the PBKDF2 iteration count SRT fixes.
	pbkdf2Iter = 2048
)

// KM states a KMRSP carries in place of a KM message when it refuses one
// (section 3.2.2).
const (
	kmStateUnsecured = 0
	kmStateNoSecret  = 3
	kmStateBadSecret = 4
)

var (
	errBadKM       = errors.New("srt: malformed keying material")
	errBadSecret   = errors.New("srt: wrong passphrase")
	errKeyLen      = errors.New("srt: key length is not 16, 24 or 32 bytes")
	errPassphrase  = errors.New("srt: passphrase is not 10 to 79 bytes")
	errUnwrapShort = errors.New("srt: wrapped key too short")
)

// keyMaterial is a decoded KM message: the salt and the even and odd stream
// encrypting keys, either of which may be absent.
type keyMaterial struct {
	salt   [kmSaltSize]byte
	keyLen int
	even   []byte
	odd    []byte
	// wrapKey is the KEK the keys were wrapped with, kept so that keys
	// sent again under the same salt need no new derivation.
	wrapKey []byte
}

// kek derives the key encrypting key of passphrase for km's salt: PBKDF2
// with HMAC-SHA1, 2048 iterations, over the low 64 bits of the salt, as
// libsrt's haicrypt does.
func (km *keyMaterial) kek(passphrase string) ([]byte, error) {
	return pbkdf2.Key(sha1.New, passphrase, km.salt[kmSaltSize-8:], pbkdf2Iter, km.keyLen)
}

// errKEKBusy is a derivation refused for want of tokens.
var errKEKBusy = errors.New("srt: too many key derivations")

// kekCacheSize bounds the KEKs a kekDeriver remembers.
const kekCacheSize = 256

// kekDeriver derives KEKs for a listener's callers, or a connection's
// refreshed keys. PBKDF2 is the costliest thing a peer can ask for, and
// one that knows no passphrase can still ask: a deriver remembers the KEKs
// of the last salts, so retransmissions cost nothing, and derives new ones
// at no more than rate a second, burst included. A listener's deriver
// also bounds each peer, by its IP address (an IPv6 one by its /64), to a
// kekPeerShare-th of rate, so that one peer cannot take every token and
// keep the others out. It is safe for concurrent use.
type kekDeriver struct {
	mu     sync.Mutex
	rate   float64 // 0 for no limit
	tokens float64
	last   time.Time
	cache  map[kekKey][]byte
	// peers are the buckets of the peers that asked lately, at peerRate
	// each; at most kekPeerCap, which a sweep at most once a second
	// (swept) frees of the full ones.
	peers    map[netip.Addr]*kekBucket
	peerRate float64
	swept    time.Time
}

type kekKey struct {
	passphrase string
	salt       [8]byte
	keyLen     int
}

// kekBucket is a peer's token bucket.
type kekBucket struct {
	tokens float64
	last   time.Time
}

// kekPeerShare is how many peers it takes to use a listener's whole rate
// of derivations, and kekPeerCap the most peers a deriver keeps a bucket
// for. Past the cap, with none of them idle, a new peer is bounded by the
// overall rate alone.
const (
	kekPeerShare = 10
	kekPeerCap   = 4096
)

func newKEKDeriver(rate float64) *kekDeriver {
	return &kekDeriver{rate: rate, tokens: rate, cache: make(map[kekKey][]byte),
		peers: make(map[netip.Addr]*kekBucket), peerRate: max(rate/kekPeerShare, 1)}
}

// refill adds the tokens of the time since last, up to burst.
func refill(tokens *float64, last *time.Time, rate float64, now time.Time) {
	if el := now.Sub(*last); el > 0 {
		*tokens = min(*tokens+el.Seconds()*rate, rate)
	}
	*last = now
}

// peerKey is the key of peer's bucket: its IPv4 address, or the /64 of
// its IPv6 one, which one host has to itself.
func peerKey(peer netip.Addr) netip.Addr {
	peer = peer.Unmap()
	if peer.Is6() {
		if p, err := peer.Prefix(64); err == nil {
			return p.Addr()
		}
	}
	return peer
}

// bucket returns the bucket of peer, under mu, or nil when there is no
// room for it.
func (d *kekDeriver) bucket(peer netip.Addr, now time.Time) *kekBucket {
	k := peerKey(peer)
	if b := d.peers[k]; b != nil {
		return b
	}
	if len(d.peers) >= kekPeerCap && now.Sub(d.swept) >= time.Second {
		d.swept = now
		for a, b := range d.peers {
			if b.tokens+now.Sub(b.last).Seconds()*d.peerRate >= d.peerRate {
				delete(d.peers, a)
			}
		}
	}
	if len(d.peers) >= kekPeerCap {
		return nil
	}
	b := &kekBucket{tokens: d.peerRate, last: now}
	d.peers[k] = b
	return b
}

// kek returns the KEK of passphrase for km's salt, or errKEKBusy. peer is
// the address of the peer that asks, the zero Addr for none.
func (d *kekDeriver) kek(km *keyMaterial, passphrase string, peer netip.Addr, now time.Time) ([]byte, error) {
	k := kekKey{passphrase, [8]byte(km.salt[kmSaltSize-8:]), km.keyLen}
	d.mu.Lock()
	if v, ok := d.cache[k]; ok {
		d.mu.Unlock()
		return v, nil
	}
	if d.rate > 0 {
		refill(&d.tokens, &d.last, d.rate, now)
		if d.tokens < 1 {
			d.mu.Unlock()
			return nil, errKEKBusy
		}
		if peer.IsValid() {
			if b := d.bucket(peer, now); b != nil {
				refill(&b.tokens, &b.last, d.peerRate, now)
				if b.tokens < 1 {
					d.mu.Unlock()
					return nil, errKEKBusy
				}
				b.tokens--
			}
		}
		d.tokens--
	}
	d.mu.Unlock()
	kek, err := km.kek(passphrase)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	if len(d.cache) >= kekCacheSize {
		clear(d.cache)
	}
	d.cache[k] = kek
	d.mu.Unlock()
	return kek, nil
}

// newKeyMaterial makes a random salt and even key of keyLen bytes.
func newKeyMaterial(rand io.Reader, keyLen int) (*keyMaterial, error) {
	if keyLen != 16 && keyLen != 24 && keyLen != 32 {
		return nil, errKeyLen
	}
	km := &keyMaterial{keyLen: keyLen, even: make([]byte, keyLen)}
	if _, err := io.ReadFull(rand, km.salt[:]); err != nil {
		return nil, err
	}
	if _, err := io.ReadFull(rand, km.even); err != nil {
		return nil, err
	}
	return km, nil
}

// marshal returns the KM message of km, its keys wrapped with the KEK of
// passphrase.
func (km *keyMaterial) marshal(passphrase string) ([]byte, error) {
	kek, err := km.kek(passphrase)
	if err != nil {
		return nil, err
	}
	km.wrapKey = kek
	var kk byte
	var keys []byte
	if km.even != nil {
		kk |= kkEven
		keys = append(keys, km.even...)
	}
	if km.odd != nil {
		kk |= kkOdd
		keys = append(keys, km.odd...)
	}
	wrapped, err := keyWrap(kek, keys)
	if err != nil {
		return nil, err
	}
	b := make([]byte, 0, kmHeaderSize+kmSaltSize+len(wrapped))
	b = append(b, 0x12) // S 0, version 1, packet type 2 (KM)
	b = binary.BigEndian.AppendUint16(b, kmSign)
	b = append(b, kk)
	b = binary.BigEndian.AppendUint32(b, 0) // KEKI: the default KEK
	b = append(b, kmCipherCTR, 0, kmSE, 0, 0, 0, kmSaltSize/4, byte(km.keyLen/4))
	b = append(b, km.salt[:]...)
	return append(b, wrapped...), nil
}

// unmarshalKM decodes the KM message b with the KEK of passphrase. A key
// that does not unwrap is errBadSecret.
func unmarshalKM(b []byte, passphrase string) (*keyMaterial, error) {
	return unmarshalKMWith(b, func(km *keyMaterial) ([]byte, error) { return km.kek(passphrase) })
}

// unmarshalKMWith is unmarshalKM with the KEK from kek, which may fail.
func unmarshalKMWith(b []byte, kek func(km *keyMaterial) ([]byte, error)) (*keyMaterial, error) {
	if len(b) < kmHeaderSize+kmSaltSize || b[0] != 0x12 || binary.BigEndian.Uint16(b[1:]) != kmSign {
		return nil, errBadKM
	}
	kk := b[3] & 3
	if kk == 0 || b[8] != kmCipherCTR || int(b[14])*4 != kmSaltSize {
		return nil, errBadKM
	}
	km := &keyMaterial{keyLen: int(b[15]) * 4}
	if km.keyLen != 16 && km.keyLen != 24 && km.keyLen != 32 {
		return nil, errBadKM
	}
	copy(km.salt[:], b[kmHeaderSize:])
	n := 1
	if kk == kkEven|kkOdd {
		n = 2
	}
	wrapped := b[kmHeaderSize+kmSaltSize:]
	if len(wrapped) < 8+n*km.keyLen {
		return nil, errBadKM
	}
	wrapped = wrapped[:8+n*km.keyLen]
	wrapKey, err := kek(km)
	if err != nil {
		return nil, err
	}
	keys, err := keyUnwrap(wrapKey, wrapped)
	if err != nil {
		return nil, err
	}
	km.wrapKey = wrapKey
	if kk&kkEven != 0 {
		km.even, keys = keys[:km.keyLen], keys[km.keyLen:]
	}
	if kk&kkOdd != 0 {
		km.odd = keys[:km.keyLen]
	}
	return km, nil
}

// keyWrapIV is the default initial value of RFC 3394 section 2.2.3.1.
var keyWrapIV = [8]byte{0xa6, 0xa6, 0xa6, 0xa6, 0xa6, 0xa6, 0xa6, 0xa6}

// keyWrap wraps key, a multiple of 8 bytes, with kek (RFC 3394 section
// 2.2.1).
func keyWrap(kek, key []byte) ([]byte, error) {
	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, err
	}
	n := len(key) / 8
	out := make([]byte, 8+len(key))
	copy(out, keyWrapIV[:])
	copy(out[8:], key)
	var buf [16]byte
	for j := range 6 {
		for i := 1; i <= n; i++ {
			copy(buf[:8], out[:8])
			copy(buf[8:], out[8*i:8*i+8])
			block.Encrypt(buf[:], buf[:])
			t := uint64(n*j + i)
			binary.BigEndian.PutUint64(out, binary.BigEndian.Uint64(buf[:8])^t)
			copy(out[8*i:], buf[8:])
		}
	}
	return out, nil
}

// keyUnwrap unwraps wrapped with kek (RFC 3394 section 2.2.2), failing with
// errBadSecret when the integrity check fails, as it does for a KEK of the
// wrong passphrase.
func keyUnwrap(kek, wrapped []byte) ([]byte, error) {
	if len(wrapped) < 24 || len(wrapped)%8 != 0 {
		return nil, errUnwrapShort
	}
	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, err
	}
	n := len(wrapped)/8 - 1
	a := binary.BigEndian.Uint64(wrapped)
	r := append([]byte(nil), wrapped[8:]...)
	var buf [16]byte
	for j := 5; j >= 0; j-- {
		for i := n; i >= 1; i-- {
			t := uint64(n*j + i)
			binary.BigEndian.PutUint64(buf[:8], a^t)
			copy(buf[8:], r[8*(i-1):8*i])
			block.Decrypt(buf[:], buf[:])
			a = binary.BigEndian.Uint64(buf[:8])
			copy(r[8*(i-1):], buf[8:])
		}
	}
	var got [8]byte
	binary.BigEndian.PutUint64(got[:], a)
	if subtle.ConstantTimeCompare(got[:], keyWrapIV[:]) != 1 {
		return nil, errBadSecret
	}
	return r, nil
}

// cryptor encrypts and decrypts payloads with the keys of a KM.
type cryptor struct {
	salt [kmSaltSize]byte
	even cipher.Block
	odd  cipher.Block
}

func newCryptor(km *keyMaterial) (*cryptor, error) {
	c := &cryptor{salt: km.salt}
	var err error
	if km.even != nil {
		if c.even, err = aes.NewCipher(km.even); err != nil {
			return nil, err
		}
	}
	if km.odd != nil {
		if c.odd, err = aes.NewCipher(km.odd); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// xor encrypts or decrypts b in place with the key kk names, for the
// packet of sequence number seq: AES-CTR with an IV of the salt's first
// 112 bits, the packet index XORed into bits 80 to 111, and a 16-bit block
// counter (section 6.2.2, libsrt's hcrypt_SetCtrIV). It reports false when
// the key is absent.
func (c *cryptor) xor(kk int, seq uint32, b []byte) bool {
	block := c.even
	if kk == kkOdd {
		block = c.odd
	}
	if block == nil {
		return false
	}
	var iv [16]byte
	copy(iv[:14], c.salt[:14])
	var pki [4]byte
	binary.BigEndian.PutUint32(pki[:], seq)
	for i := range 4 {
		iv[10+i] ^= pki[i]
	}
	cipher.NewCTR(block, iv[:]).XORKeyStream(b, b)
	return true
}
