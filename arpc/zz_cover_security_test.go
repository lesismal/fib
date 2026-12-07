package arpc

import (
	"testing"
)

// countTask counts the times a task pool ran it as a task.
type countTask struct{ ran int }

func (c *countTask) RunTask() { c.ran++ }

// A Client with no task pool, neither its Handler's nor its engine's, runs a
// handler on the goroutine that read it, at once, and reports it taken: there
// is no queue to be full.
func TestSubmitWithoutAPool(t *testing.T) {
	c := newClient(DefaultCodec, NewHandler())
	if c.taskPool() != nil {
		t.Fatal("a Client with no connection has a task pool")
	}
	task := &countTask{}
	ran := false
	if !c.submit(task, func() { ran = true }) {
		t.Fatal("submit refused a handler with no pool to fill")
	}
	if !ran {
		t.Fatal("the handler had not run when submit returned")
	}
	if task.ran != 0 {
		t.Fatalf("the task ran %d times as a pool task", task.ran)
	}
}
