package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import "os"
import "strconv"

// TaskKind tells a worker what to do next.
type TaskKind int

const (
	WaitTask   TaskKind = iota // nothing to hand out right now; ask again soon
	MapTask                    // run Map on one input file
	ReduceTask                 // run Reduce on one partition
	ExitTask                   // the whole job is finished
)

// GetTask: a worker asks for work. The worker sends nothing, because the
// coordinator tracks tasks, not workers.
type GetTaskArgs struct{}

type GetTaskReply struct {
	Kind    TaskKind
	ID      int    // map task number or reduce partition number
	File    string // input file (map tasks only)
	NMap    int    // a reduce task reads one intermediate file per map task
	NReduce int    // a map task writes one intermediate file per partition
}

// TaskDone: a worker reports that a task's output files are in place.
type TaskDoneArgs struct {
	Kind TaskKind
	ID   int
}

type TaskDoneReply struct{}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
