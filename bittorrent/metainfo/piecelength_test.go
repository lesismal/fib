package metainfo

import (
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
)

// v1Info is a single-file v1 info dictionary of length bytes in pieces of
// pl, with as many piece hashes as that takes.
func v1Info(length, pl int64) string {
	n := (length + pl - 1) / pl
	pieces := strings.Repeat("x", int(n)*20)
	return "d6:lengthi" + strconv.FormatInt(length, 10) + "e4:name1:a12:piece lengthi" +
		strconv.FormatInt(pl, 10) + "e6:pieces" + strconv.Itoa(len(pieces)) + ":" + pieces + "e"
}

// A piece length past MaxPieceLength is refused, however few pieces it
// makes: an info dictionary from a stranger must not make a client
// allocate 2^59 bytes for a piece.
func TestMaxPieceLength(t *testing.T) {
	for _, pl := range []int64{MaxPieceLength + 1, MaxPieceLength * 2, 1 << 40, 1 << 59, 1 << 60} {
		if _, err := ParseInfo([]byte(v1Info(10, pl))); err == nil {
			t.Errorf("piece length %d accepted", pl)
		}
	}
	info, err := ParseInfo([]byte(v1Info(10, MaxPieceLength)))
	if err != nil {
		t.Fatalf("piece length MaxPieceLength: %v", err)
	}
	// The buffer for a piece is the size of the data, not of the piece
	// length.
	if got := info.MaxPieceSize(); got != 10 {
		t.Fatalf("MaxPieceSize %d, want 10", got)
	}
	info, err = ParseInfo([]byte(v1Info(3*BlockSize+1, BlockSize)))
	if err != nil {
		t.Fatal(err)
	}
	if got := info.MaxPieceSize(); got != BlockSize {
		t.Fatalf("MaxPieceSize %d, want %d", got, BlockSize)
	}

	fsys := fstest.MapFS{"f": {Data: []byte("data")}}
	if _, err := (&Builder{Version: V1, PieceLength: MaxPieceLength * 2}).Build(fsys, "f"); err == nil {
		t.Error("Builder made a torrent of a piece length past MaxPieceLength")
	}
	mi, err := (&Builder{Version: Hybrid, PieceLength: MaxPieceLength}).Build(fsys, "f")
	if err != nil {
		t.Fatalf("Builder at MaxPieceLength: %v", err)
	}
	if mi.Info.MaxPieceSize() != 4 {
		t.Fatalf("MaxPieceSize %d", mi.Info.MaxPieceSize())
	}
}
