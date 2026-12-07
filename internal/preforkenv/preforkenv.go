// Package preforkenv holds the environment variables package prefork starts
// its children with, which say that a process is a child, which one, how many
// there are, the NUMA node it was placed on and the descriptor of its
// master's reuseport broker.
//
// A child reads them, but must not pass them on: a program it starts in turn,
// a shell, a helper or another fib program, would take itself for a prefork
// child, listen with SO_REUSEPORT and ask a broker through a descriptor
// number that is not its own. So init takes them out of the process's
// environment as soon as fib is loaded, before main can start anything, and
// Get answers from what it took.
package preforkenv

import "os"

// The variables, set by package prefork in each child it starts.
const (
	// Child is the child's index, from 1.
	Child = "FIB_PREFORK_CHILD"
	// Children is how many children the master started.
	Children = "FIB_PREFORK_CHILDREN"
	// Node is the NUMA node the child was placed on.
	Node = "FIB_PREFORK_NODE"
	// BrokerFD is the descriptor of the child's end of the socket pair to
	// its master's reuseport broker.
	BrokerFD = "FIB_PREFORK_BALANCE_FD"
)

// names lists the variables init takes.
var names = [...]string{Child, Children, Node, BrokerFD}

// taken holds the values the process was started with, written by init only
// and read-only afterwards.
var taken map[string]string

func init() { take() }

// take moves the variables the process has out of its environment and into
// taken.
func take() {
	taken = make(map[string]string, len(names))
	for _, name := range names {
		if v, ok := os.LookupEnv(name); ok {
			taken[name] = v
			_ = os.Unsetenv(name)
		}
	}
}

// Get returns the variable name: a value set in the environment since init
// took it, as a test sets one to act as a child, or else the value the
// process was started with, or "".
func Get(name string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return taken[name]
}
