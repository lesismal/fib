package taskpool

import "strconv"

// Sharding selects how a ModeAdaptive pool assigns its tasks to its shards,
// which are its queues and the workers serving them. The zero value is
// ShardByTask.
type Sharding uint8

const (
	// ShardByTask, the default, sends a task that implements ShardKeyer to the
	// shard its key picks, so that the tasks of one key keep to one shard, and
	// with its workers running on one CPU until a backlog brings more in, keep
	// to that CPU's caches. A task that is not a ShardKeyer goes to the shard
	// of the P the submitter runs on. fib's engines give their connection
	// rounds a key, and their HTTP/2 and HTTP/3 handlers the connection's key.
	//
	// On a narrow host the shards share one socket's caches, and a batch that
	// touches several keyed shards wakes a worker in each: an 8-core host's
	// echo-WebSocket A/B put ShardByP 2-9% ahead of this default. The keyed
	// default is for the wider hosts where a connection's shard keeps its
	// workers, and its caches, to that connection.
	ShardByTask Sharding = iota
	// ShardByP sends every task to the shard of the P the submitter runs on,
	// the lighter of that one and another when it has a backlog. It spreads
	// submissions with the submitters, and a task may run on any shard's
	// worker.
	ShardByP
)

// String names s as the constant that declares it.
func (s Sharding) String() string {
	switch s {
	case ShardByTask:
		return "by task"
	case ShardByP:
		return "by P"
	}
	return "Sharding(" + strconv.Itoa(int(s)) + ")"
}

// ShardKeyer is a Task that names the shard it keeps to when its pool is
// sharded by task; see Sharding. The key of a connection is constant for its
// life, so every task of that connection shares a shard, whatever the number
// of keys.
type ShardKeyer interface {
	ShardKey() uint32
}

// pickTask returns the shard task goes to: the one its key picks when the
// pool is sharded by task and the task is a ShardKeyer, and the shard pick
// chooses otherwise.
func (b *adaptiveBackend) pickTask(task Task) *adaptivePool {
	if b.sharding == ShardByTask {
		if k, ok := task.(ShardKeyer); ok {
			return b.shards[int(k.ShardKey())%len(b.shards)]
		}
	}
	return b.pick()
}
