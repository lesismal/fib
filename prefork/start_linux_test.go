package prefork

import (
	"path/filepath"
	"runtime"
	"testing"
)

// noCPU is a CPU number within the mask placeThread hands the kernel that no
// machine has.
const noCPU = cpuWords*64 - 1

// placeThread fails, and leaves the thread as it was, when it cannot move
// the thread onto the slot's CPUs or bind its memory to the slot's node.
func TestPlaceThreadErrors(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	before, err := usableCPUs()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := placeThread(slot{cpus: []int{noCPU}}, false); err == nil {
		t.Fatal("placing on a CPU no machine has: want an error")
	}
	if _, _, err := getMempolicy(); err != nil {
		t.Skipf("get_mempolicy: %v", err)
	}
	if _, err := placeThread(slot{node: nodeWords*64 - 1, cpus: before[:1]}, true); err == nil {
		t.Fatal("binding to a node no machine has: want an error")
	}
	if after, err := usableCPUs(); err != nil || len(after) != len(before) {
		t.Fatalf("the thread's CPUs after the failed placements: %v, %v; before %v", after, err, before)
	}
}

func TestStartErrors(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := start(missing, 1, 1, 1, nil, nil, false); err == nil {
		t.Fatal("starting a program that does not exist: want an error")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if _, err := start(missing, 1, 1, 1, nil, &slot{cpus: []int{noCPU}}, false); err == nil {
		t.Fatal("a placement that fails: want an error")
	}
}
