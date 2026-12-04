package prefork

import (
	"reflect"
	"testing"
	"testing/fstest"
)

func TestReadTopologyErrors(t *testing.T) {
	// A node entry that is a file rather than a directory cannot be listed.
	if _, err := readTopology(fstest.MapFS{"node": &fstest.MapFile{Data: []byte("x")}}, []int{0}); err == nil {
		t.Fatal("an unreadable node directory: want an error")
	}
	// A node directory without its cpulist.
	if _, err := readTopology(fstest.MapFS{"node/node0/meminfo": &fstest.MapFile{}}, []int{0}); err == nil {
		t.Fatal("a node without a cpulist: want an error")
	}
}

// A CPU whose sibling list does not parse is a core of its own.
func TestSiblingOrderBadList(t *testing.T) {
	fsys := fstest.MapFS{
		"cpu/cpu0/topology/thread_siblings_list": &fstest.MapFile{Data: []byte("zero\n")},
		"cpu/cpu1/topology/thread_siblings_list": &fstest.MapFile{Data: []byte("1\n")},
	}
	if got := siblingOrder(fsys, []int{0, 1}); !reflect.DeepEqual(got, []int{0, 1}) {
		t.Fatalf("siblingOrder = %v", got)
	}
}
