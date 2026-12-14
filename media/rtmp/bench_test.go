package rtmp

import "testing"

// BenchmarkWriteMessage measures what one published frame costs the RTMP
// connection: the chunking of a message at the peer's chunk size (128 bytes
// until it sets another), header formats and all, and the Output that hands
// the chunks to the socket. A 30 KB video message is an intra frame's, and a
// 400-byte audio one an AAC packet's.
func BenchmarkWriteMessage(b *testing.B) {
	c := NewConn(ConnConfig{Output: func([]byte) error { return nil }})
	for _, tc := range []struct {
		name    string
		typ     uint8
		payload int
	}{
		{"video", 9, 30000},
		{"audio", 8, 400},
	} {
		b.Run(tc.name, func(b *testing.B) {
			m := &Message{Type: tc.typ, StreamID: 1, Payload: make([]byte, tc.payload)}
			b.SetBytes(int64(tc.payload))
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				m.Timestamp = uint32(i)
				if err := c.WriteMessage(m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
