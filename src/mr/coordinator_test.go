package mr

import (
	"testing"
	"time"
)

func get(c *Coordinator) GetTaskReply {
	var r GetTaskReply
	c.GetTask(&GetTaskArgs{}, &r)
	return r
}

func finish(c *Coordinator, kind TaskKind, id int) {
	c.TaskDone(&TaskDoneArgs{Kind: kind, ID: id}, &TaskDoneReply{})
}

func expectTask(t *testing.T, c *Coordinator, kind TaskKind, id int) {
	t.Helper()
	if r := get(c); r.Kind != kind || r.ID != id {
		t.Fatalf("got kind %v id %v, want kind %v id %v", r.Kind, r.ID, kind, id)
	}
}

func TestReduceWaitsForAllMaps(t *testing.T) {
	c := newCoordinator([]string{"a", "b"}, 1)
	expectTask(t, c, MapTask, 0)
	expectTask(t, c, MapTask, 1)
	finish(c, MapTask, 0)
	expectTask(t, c, WaitTask, 0) // map 1 is still running
	finish(c, MapTask, 1)
	expectTask(t, c, ReduceTask, 0)
	if c.Done() {
		t.Fatal("done while a reduce is running")
	}
	finish(c, ReduceTask, 0)
	expectTask(t, c, ExitTask, 0)
	if !c.Done() {
		t.Fatal("not done after the last reduce")
	}
}

func TestExpiredLeaseIsReassigned(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)
	expectTask(t, c, MapTask, 0)
	expectTask(t, c, WaitTask, 0)
	c.tasks[0].started = time.Now().Add(-leaseTime - time.Second)
	expectTask(t, c, MapTask, 0)
}

func TestDuplicateAndLateReportsAreIgnored(t *testing.T) {
	c := newCoordinator([]string{"a", "b"}, 2)
	get(c)
	get(c)
	finish(c, MapTask, 0)
	finish(c, MapTask, 0) // must not count as map 1
	expectTask(t, c, WaitTask, 0)
	finish(c, MapTask, 1)
	finish(c, MapTask, 1) // must not count as reduce 1
	expectTask(t, c, ReduceTask, 0)
	expectTask(t, c, ReduceTask, 1)
}
