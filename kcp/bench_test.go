package kcp

import "testing"

// The benchmarks of the KCP layers with no socket in the way: the ARQ on a
// link that delivers each packet at once, the crypt of a datagram and the
// forward error correction of a set of shards. They are run for a benchmark
// task, never by CI; the session benchmarks, which run fib and
// github.com/xtaci/kcp-go over a UDP socket for a comparison of the two,
// are in kcp/interop.
//
//	cd kcp && go test -run '^$' -bench . -benchmem -benchtime 2s -timeout 20m

// benchPacket is the KCP packet the crypt and FEC benchmarks frame: a full
// MTU of segment header and data.
const benchPacket = DefaultMTU

// benchKey is the key of the crypt benchmarks, of the length of AES-256's.
func benchKey() []byte {
	k := make([]byte, 32)
	for i := range k {
		k[i] = byte(i*29 + 1)
	}
	return k
}

// mustCrypt is a Crypt of a constructor that cannot fail on benchKey.
func mustCrypt(c *Crypt, err error) *Crypt {
	if err != nil {
		panic(err)
	}
	return c
}

// BenchmarkCrypt is the crypt of one datagram: seal it and open it again,
// as a session does on the way out and on the way in. The allocs are those
// of a sealed datagram, which is none: the crypt works in place.
func BenchmarkCrypt(b *testing.B) {
	key := benchKey()
	for _, tc := range []struct {
		name string
		make func() *Crypt
	}{
		{"none", NewNoneCrypt},
		{"xor", func() *Crypt { return mustCrypt(NewXORCrypt(key)) }},
		{"aes", func() *Crypt { return mustCrypt(NewAESCrypt(key)) }},
		{"aes-128-gcm", func() *Crypt { return mustCrypt(NewAESGCMCrypt(key[:16])) }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := tc.make()
			ch := c.headerSize()
			buf := make([]byte, ch+benchPacket, ch+benchPacket+c.trailerSize())
			for i := range buf[ch:] {
				buf[ch+i] = byte(i*7 + i>>8)
			}
			b.SetBytes(benchPacket)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := c.open(c.seal(buf)); err != nil {
					b.Fatalf("open: %v", err)
				}
			}
		})
	}
}

// BenchmarkFECEncode is kcp-go's FEC encoder on one data shard of a 10/3
// set: the shard is stamped with its sequence number, copied into the set,
// and every tenth shard is followed by the three parity shards of the set's
// Reed-Solomon code, so a tenth of the parity's cost is in this number.
func BenchmarkFECEncode(b *testing.B) {
	enc, err := newFECEncoder(10, 3)
	if err != nil {
		b.Fatal(err)
	}
	hdr := make([]byte, fecHeaderSizePlus2+benchPacket)
	for i := range hdr[fecHeaderSizePlus2:] {
		hdr[fecHeaderSizePlus2+i] = byte(i*7 + i>>8)
	}
	b.SetBytes(benchPacket)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = enc.add(hdr, int64(i))
	}
}

// fecShards is the shards of n sets of a 10/3 code as the encoder frames
// them: seqid(4), type(2), the size of what follows(2) and the packet. In
// the lossy half the fourth data shard of each set is withheld, so that the
// third parity shard of the set has to rebuild it.
func fecShards(b *testing.B, n int, lossy bool) [][]byte {
	b.Helper()
	enc, err := newFECEncoder(10, 3)
	if err != nil {
		b.Fatal(err)
	}
	packet := make([]byte, fecHeaderSizePlus2+benchPacket)
	hdr := packet[fecHeaderSize:]
	for i := range hdr[fecHeaderSizePlus2:] {
		hdr[fecHeaderSizePlus2+i] = byte(i*7 + i>>8)
	}
	shards := make([][]byte, 0, n*13)
	for i := 0; i < n; i++ {
		for d := 0; d < 10; d++ {
			parity := enc.add(hdr, int64(i*10+d))
			if lossy && d == 4 {
				continue
			}
			shards = append(shards, append([]byte(nil), hdr...))
			for _, p := range parity {
				shards = append(shards, append([]byte(nil), p...))
			}
		}
	}
	return shards
}

// BenchmarkFECDecode is the FEC decoder on the shards of a clean stream:
// every datagram of a 10/3 set arrives, and the size is that of one
// received shard.
func BenchmarkFECDecode(b *testing.B) {
	dec, err := newFECDecoder(10, 3)
	if err != nil {
		b.Fatal(err)
	}
	stream := fecShards(b, 512, false)
	b.SetBytes(benchPacket)
	b.ResetTimer()
	for i, n := 0, 0; i < b.N; i++ {
		if n == len(stream) { // the stream's sequence numbers start over
			n = 0
			if dec, err = newFECDecoder(10, 3); err != nil {
				b.Fatal(err)
			}
		}
		_ = dec.decode(stream[n])
		n++
	}
}

// BenchmarkFECRecover is the FEC decoder on a stream that lost one data
// shard of each set: the number is that of one received shard, of which
// there are 13 for the 10 data shards that came and the 3 parity, and one
// data shard of the ten is rebuilt from the parity.
func BenchmarkFECRecover(b *testing.B) {
	dec, err := newFECDecoder(10, 3)
	if err != nil {
		b.Fatal(err)
	}
	stream := fecShards(b, 512, true)
	b.SetBytes(benchPacket)
	b.ResetTimer()
	for i, n := 0, 0; i < b.N; i++ {
		if n == len(stream) { // the stream's sequence numbers start over
			n = 0
			if dec, err = newFECDecoder(10, 3); err != nil {
				b.Fatal(err)
			}
		}
		_ = dec.decode(stream[n])
		n++
	}
}

// BenchmarkKCP is the ARQ alone: a 1 KiB message queued on one KCP is
// flushed into another KCP at once, with nothing in between, and the
// return packet of acknowledgements flushes back before the message is
// read, so the number is the cost of one message and its acknowledgement in
// the ARQ itself, with no socket, timer or datagram in the way.
func BenchmarkKCP(b *testing.B) {
	const msg = 1024
	var ks [2]*KCP
	var now uint32
	// The output of a flush is a slice the KCP reuses: each side copies it
	// into a buffer of its own before handing it to the other, as a session
	// copies it into a datagram.
	bufs := [2][]byte{make([]byte, DefaultMTU+Overhead), make([]byte, DefaultMTU+Overhead)}
	deliver := func(from int) func([]byte) {
		return func(p []byte) {
			n := copy(bufs[from], p)
			if err := ks[1-from].Input(bufs[from][:n], now); err != nil {
				b.Fatalf("input: %v", err)
			}
		}
	}
	ks[0] = New(1, deliver(0))
	ks[1] = New(1, deliver(1))
	for _, k := range ks {
		k.NoDelay(1, 10, 2, true)
		k.SetWindow(DefaultSendWindow, DefaultRecvWindow)
	}
	m := make([]byte, msg)
	got := make([]byte, msg)
	b.SetBytes(msg)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := ks[0].Send(m); err != nil {
			b.Fatal(err)
		}
		now++
		ks[0].Flush(now)
		ks[1].Flush(now)
		if _, err := ks[1].Recv(got); err != nil {
			b.Fatal(err)
		}
	}
}
