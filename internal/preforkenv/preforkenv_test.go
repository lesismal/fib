package preforkenv

import (
	"os"
	"testing"
)

// TestTake checks that the variables a child is started with are taken out
// of the environment, so the programs it starts do not inherit them, and
// still read through Get; that one set since wins; and that other variables
// are left alone.
func TestTake(t *testing.T) {
	saved := taken
	t.Cleanup(func() { taken = saved })
	for _, name := range names {
		t.Setenv(name, "")
	}
	t.Setenv("FIB_PREFORK_OTHER", "kept")
	os.Setenv(Child, "2")
	os.Setenv(Children, "4")
	os.Setenv(Node, "1")
	os.Setenv(BrokerFD, "3")
	take()
	for name, want := range map[string]string{Child: "2", Children: "4", Node: "1", BrokerFD: "3"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s=%q left in the environment", name, v)
		}
		if got := Get(name); got != want {
			t.Errorf("Get(%s) = %q, want %q", name, got, want)
		}
	}
	if os.Getenv("FIB_PREFORK_OTHER") != "kept" {
		t.Error("a variable that is not prefork's was taken")
	}
	t.Setenv(Child, "")
	if got := Get(Child); got != "" {
		t.Errorf("Get(Child) = %q after it was set empty, want it", got)
	}
	if got := Get("FIB_PREFORK_UNKNOWN"); got != "" {
		t.Errorf("Get of a variable never set = %q", got)
	}
}
