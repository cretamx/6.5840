package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/tester1"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}


type entry struct {
	value   string
	version rpc.Tversion // how many times the key has been written
}

type KVServer struct {
	mu   sync.Mutex // each RPC runs in its own goroutine
	data map[string]entry
}

func MakeKVServer() *KVServer {
	return &KVServer{data: make(map[string]entry)}
}

// Get returns the value and version for args.Key, if args.Key
// exists. Otherwise, Get returns ErrNoKey.
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	e, ok := kv.data[args.Key]
	if !ok {
		reply.Err = rpc.ErrNoKey
		return
	}
	reply.Value = e.value
	reply.Version = e.version
	reply.Err = rpc.OK
}

// Update the value for a key if args.Version matches the version of
// the key on the server. If versions don't match, return ErrVersion.
// If the key doesn't exist, Put installs the value if the
// args.Version is 0, and returns ErrNoKey otherwise.
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	// The check and the write happen under one lock, so of several clients
	// writing with the same version, exactly one succeeds.
	e, ok := kv.data[args.Key] // a missing key reads as version 0
	switch {
	case !ok && args.Version != 0:
		reply.Err = rpc.ErrNoKey
	case args.Version != e.version:
		reply.Err = rpc.ErrVersion
	default:
		kv.data[args.Key] = entry{args.Value, e.version + 1}
		reply.Err = rpc.OK
	}
}

// You can ignore Kill() for this lab
func (kv *KVServer) Kill() {
}


// You can ignore all arguments; they are for replicated KVservers
func StartKVServer(ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []tester.IService {
	kv := MakeKVServer()
	return []tester.IService{kv}
}
