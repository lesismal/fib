package stun

import (
	"net/netip"
	"testing"
)

// Benchmarks for the messages a TURN or ICE path decodes and builds per
// packet: a Binding request as a client sends it, a success response carrying
// an XOR-MAPPED-ADDRESS, and the request a TURN client authenticates.

func BenchmarkDecodeBindingRequest(b *testing.B) {
	var m Message
	b.SetBytes(int64(len(sampleRequest)))
	b.ReportAllocs()
	for b.Loop() {
		if err := m.Decode(sampleRequest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeIPv4Response(b *testing.B) {
	var m Message
	b.SetBytes(int64(len(sampleIPv4Response)))
	b.ReportAllocs()
	for b.Loop() {
		if err := m.Decode(sampleIPv4Response); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeLongTermRequest(b *testing.B) {
	var m Message
	b.SetBytes(int64(len(sampleLongTermRequest)))
	b.ReportAllocs()
	for b.Loop() {
		if err := m.Decode(sampleLongTermRequest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBuildBindingResponse(b *testing.B) {
	id := [TransactionIDSize]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	addr := netip.MustParseAddrPort("198.51.100.10:40000")
	var m Message
	b.ReportAllocs()
	for b.Loop() {
		m.Reset()
		m.Build(BindingSuccess, id)
		m.AddXORAddress(AttrXORMappedAddress, addr)
		m.AddString(AttrSoftware, "fib/1")
	}
}

func BenchmarkReadAddress(b *testing.B) {
	var m Message
	if err := m.Decode(sampleIPv4Response); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.XORAddress(AttrXORMappedAddress); err != nil {
			b.Fatal(err)
		}
	}
}
