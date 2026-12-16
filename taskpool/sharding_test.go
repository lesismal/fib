package taskpool

import (
	"sync/atomic"
	"testing"
)

// keyedTask is a task with a ShardKey of its own, as an engine's connection
// round has the connection's descriptor.
type keyedTask struct {
	key uint32
	ran *atomic.Int64
}

func (t *keyedTask) RunTask() {
	if t.ran != nil {
		t.ran.Add(1)
	}
}

func (t *keyedTask) ShardKey() uint32 { return t.key }

// An adaptive pool shards by task key unless the caller asks for the P, and
// the constructors that take no AdaptiveConfig get the same.
func TestShardingDefaultsToTaskKey(t *testing.T) {
	configs := map[string]*TaskPool{
		"NewAdaptive": NewAdaptive(AdaptiveConfig{Name: "test", MaxWorkers: 32, QueueSize: 16}),
		"NewWithMode": NewWithMode("test", ModeAdaptive, 32, 16),
		"New":         New("test", 32, 16),
	}
	for name, tp := range configs {
		b := tp.backend.(*adaptiveBackend)
		if b.sharding != ShardByTask {
			t.Errorf("%s: sharding = %v, want ShardByTask", name, b.sharding)
		}
		tp.Stop()
	}
}

// shardedPool makes a pool with enough shards to test the key's routing, or
// reports that this machine has only one shard to route to.
func shardedPool(t *testing.T, sharding Sharding) (*TaskPool, *adaptiveBackend) {
	t.Helper()
	tp := NewAdaptive(AdaptiveConfig{Name: "test", MaxWorkers: 8 * 8, QueueSize: 64, Sharding: sharding})
	b := tp.backend.(*adaptiveBackend)
	if len(b.shards) < 2 {
		tp.Stop()
		t.Skipf("only %d shard on this machine", len(b.shards))
	}
	return tp, b
}

// A keyed task goes to the shard of its key modulo the shard count, whatever
// the key, and the same key keeps to the same shard.
func TestShardingByTaskPicksShardOfKey(t *testing.T) {
	tp, b := shardedPool(t, ShardByTask)
	defer tp.Stop()
	for key := uint32(0); key < uint32(4*len(b.shards)); key++ {
		task := &keyedTask{key: key}
		want := b.shards[int(key)%len(b.shards)]
		if got := b.pickTask(task); got != want {
			t.Fatalf("pickTask(key %d) = shard %d, want shard %d", key, got.index, want.index)
		}
	}
}

// ShardByP ignores a task's key: the task is placed by pick, which with empty
// queues is the submitter's P shard.
func TestShardingByPIgnoresKey(t *testing.T) {
	tp, b := shardedPool(t, ShardByP)
	defer tp.Stop()
	for key := uint32(0); key < uint32(4*len(b.shards)); key++ {
		task := &keyedTask{key: key}
		if got, want := b.pickTask(task), b.pick(); got != want {
			t.Fatalf("pickTask(key %d) = shard %d, want shard %d from pick", key, got.index, want.index)
		}
	}
}

// A task that is not a ShardKeyer is placed by pick under either setting.
func TestShardingUnkeyedFallsBackToPick(t *testing.T) {
	for _, sharding := range []Sharding{ShardByTask, ShardByP} {
		tp, b := shardedPool(t, sharding)
		task := taskFunc(func() {})
		if got, want := b.pickTask(task), b.pick(); got != want {
			t.Errorf("%v: pickTask(unkeyed) = shard %d, want shard %d from pick", sharding, got.index, want.index)
		}
		tp.Stop()
	}
}

// A batch of keyed tasks is accepted whole, each task runs once, and the
// keys' shards are all served, whether the keys spread over every shard or
// fall on one.
func TestShardingBatchRunsEachTaskOnce(t *testing.T) {
	tp, b := shardedPool(t, ShardByTask)
	defer tp.Stop()
	var ran atomic.Int64
	for _, keys := range []int{1, len(b.shards), 3*len(b.shards) + 1} {
		const perKey = 8
		tasks := make([]Task, 0, keys*perKey)
		for k := 0; k < keys; k++ {
			for i := 0; i < perKey; i++ {
				tasks = append(tasks, &keyedTask{key: uint32(k), ran: &ran})
			}
		}
		before := ran.Load()
		if n := tp.GoTasks(tasks); n != len(tasks) {
			t.Fatalf("GoTasks accepted %d of %d", n, len(tasks))
		}
		want := before + int64(len(tasks))
		waitFor(t, "the batch's tasks to run", func() bool { return ran.Load() == want })
	}
}

func TestShardingString(t *testing.T) {
	if got := ShardByTask.String(); got != "by task" {
		t.Errorf("ShardByTask = %q", got)
	}
	if got := ShardByP.String(); got != "by P" {
		t.Errorf("ShardByP = %q", got)
	}
}
