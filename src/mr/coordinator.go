package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// A worker holds a task on a lease. If it hasn't reported back when the
// lease runs out, we assume it died and give the task to someone else.
// It may only be slow, so two workers can run the same task; the worker's
// atomic renames are what make that safe.
const leaseTime = 10 * time.Second

type taskState int

const (
	idle taskState = iota
	running
	done
)

type task struct {
	state   taskState
	started time.Time // when the current lease began
}

type Coordinator struct {
	mu      sync.Mutex // each RPC runs in its own goroutine, so guard everything
	files   []string
	nReduce int

	phase     TaskKind // MapTask, then ReduceTask, then ExitTask
	tasks     []task   // tasks of the current phase only
	remaining int      // tasks in this phase that aren't done
}

// GetTask is the RPC a worker calls when it has nothing to do.
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == ExitTask {
		reply.Kind = ExitTask
		return nil
	}

	for i := range c.tasks {
		t := &c.tasks[i]
		expired := t.state == running && time.Since(t.started) > leaseTime
		if t.state != idle && !expired {
			continue
		}
		t.state = running
		t.started = time.Now()

		reply.Kind = c.phase
		reply.ID = i
		reply.NMap = len(c.files)
		reply.NReduce = c.nReduce
		if c.phase == MapTask {
			reply.File = c.files[i]
		}
		return nil
	}

	// Everything is leased out. The worker must stay around: one of those
	// leases may expire, or the next phase may begin.
	reply.Kind = WaitTask
	return nil
}

// TaskDone is the RPC a worker calls after its output files are in place.
func (c *Coordinator) TaskDone(args *TaskDoneArgs, reply *TaskDoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Ignore stragglers: a map report arriving during the reduce phase, or
	// a second report for a task that was run twice. Counting either would
	// end the phase too early.
	if args.Kind != c.phase || args.ID < 0 || args.ID >= len(c.tasks) ||
		c.tasks[args.ID].state == done {
		return nil
	}

	c.tasks[args.ID].state = done
	c.remaining--
	if c.remaining == 0 {
		c.nextPhase()
	}
	return nil
}

// nextPhase is the barrier between map and reduce: no reduce task can start
// until every map task is done, because any map may emit any key.
// The caller must hold c.mu.
func (c *Coordinator) nextPhase() {
	if c.phase == MapTask {
		c.startPhase(ReduceTask, c.nReduce)
	} else {
		c.startPhase(ExitTask, 0)
	}
}

func (c *Coordinator) startPhase(phase TaskKind, n int) {
	c.phase = phase
	c.tasks = make([]task, n) // the zero value is idle
	c.remaining = n
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == ExitTask
}

func newCoordinator(files []string, nReduce int) *Coordinator {
	c := &Coordinator{files: files, nReduce: nReduce}
	c.startPhase(MapTask, len(files))
	return c
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := newCoordinator(files, nReduce)
	c.server()
	return c
}
