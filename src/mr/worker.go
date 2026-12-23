package mr

import (
	"bufio"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
//
// A worker keeps no state between tasks, so it can be killed at any moment
// and all that is lost is the task it was running.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	for {
		var t GetTaskReply
		if !call("Coordinator.GetTask", &GetTaskArgs{}, &t) {
			return
		}

		var err error
		switch t.Kind {
		case MapTask:
			err = runMap(t, mapf)
		case ReduceTask:
			err = runReduce(t, reducef)
		case WaitTask:
			time.Sleep(200 * time.Millisecond)
			continue
		case ExitTask:
			return
		}

		if err != nil {
			// Don't report it done: the lease will expire and the
			// coordinator will hand the task out again.
			log.Printf("task %d failed: %v", t.ID, err)
			time.Sleep(time.Second)
			continue
		}
		call("Coordinator.TaskDone", &TaskDoneArgs{Kind: t.Kind, ID: t.ID}, &TaskDoneReply{})
	}
}

// intermediateName is where map task m leaves its output for partition r.
func intermediateName(m, r int) string {
	return fmt.Sprintf("mr-%d-%d", m, r)
}

// runMap runs Map on one file and splits the output into NReduce partitions.
func runMap(t GetTaskReply, mapf func(string, string) []KeyValue) error {
	content, err := os.ReadFile(t.File)
	if err != nil {
		return err
	}

	// Every worker hashes a key the same way, so all the values for a key
	// land in the same partition whichever worker produced them.
	partitions := make([][]KeyValue, t.NReduce)
	for _, kv := range mapf(t.File, string(content)) {
		r := ihash(kv.Key) % t.NReduce
		partitions[r] = append(partitions[r], kv)
	}

	for r, kvs := range partitions {
		err := writeAtomic(intermediateName(t.ID, r), func(w io.Writer) error {
			enc := json.NewEncoder(w)
			for _, kv := range kvs {
				if err := enc.Encode(kv); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// runReduce gathers one partition from every map task, groups it by key,
// and runs Reduce once per key.
func runReduce(t GetTaskReply, reducef func(string, []string) string) error {
	var kvs []KeyValue
	for m := 0; m < t.NMap; m++ {
		part, err := readKeyValues(intermediateName(m, t.ID))
		if err != nil {
			return err
		}
		kvs = append(kvs, part...)
	}

	// Sorting puts equal keys next to each other, so each group is a run.
	sort.Slice(kvs, func(i, j int) bool { return kvs[i].Key < kvs[j].Key })

	return writeAtomic(fmt.Sprintf("mr-out-%d", t.ID), func(w io.Writer) error {
		for i := 0; i < len(kvs); {
			key := kvs[i].Key
			var values []string
			for ; i < len(kvs) && kvs[i].Key == key; i++ {
				values = append(values, kvs[i].Value)
			}
			if _, err := fmt.Fprintf(w, "%v %v\n", key, reducef(key, values)); err != nil {
				return err
			}
		}
		return nil
	})
}

func readKeyValues(name string) ([]KeyValue, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var kvs []KeyValue
	dec := json.NewDecoder(bufio.NewReader(f))
	for {
		var kv KeyValue
		if err := dec.Decode(&kv); err == io.EOF {
			return kvs, nil
		} else if err != nil {
			return nil, err
		}
		kvs = append(kvs, kv)
	}
}

// writeAtomic writes to a temporary file, then renames it into place. A
// rename either happens or doesn't, so nobody ever sees a half-written file,
// even if this worker is killed or another one is running the same task.
func writeAtomic(name string, write func(io.Writer) error) error {
	f, err := os.CreateTemp(".", "mr-tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // does nothing once the rename has succeeded
	defer f.Close()

	w := bufio.NewWriter(f)
	if err := write(w); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), name)
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
