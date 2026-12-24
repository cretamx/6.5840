package lock

import (
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
)

// how long to wait before checking a lock that someone else holds
const pollDelay = 20 * time.Millisecond

// The lock is one key in the k/v server. Its value is the holder's id, or
// the empty string when the lock is free.
type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck      kvtest.IKVClerk
	key     string
	id      string       // identifies this client as the holder
	version rpc.Tversion // the key's version while we hold the lock
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// Use l as the key to store the "lock state" (you would have to decide
// precisely what the lock state is).
func MakeLock(ck kvtest.IKVClerk, l string) *Lock {
	return &Lock{ck: ck, key: l, id: kvtest.RandValue(16)}
}

func (lk *Lock) Acquire() {
	for {
		holder, version, err := lk.ck.Get(lk.key)

		if err == rpc.OK && holder == lk.id {
			// An earlier Put returned ErrMaybe, and it did go through.
			lk.version = version
			return
		}

		if err == rpc.ErrNoKey || holder == "" {
			// Free. If several clients see this, they all Put with the same
			// version and the server lets only one of them win.
			if lk.ck.Put(lk.key, lk.id, version) == rpc.OK {
				lk.version = version + 1
				return
			}
			continue // lost the race, or ErrMaybe: Get will tell us which
		}

		time.Sleep(pollDelay)
	}
}

func (lk *Lock) Release() {
	// Nobody else writes the key while we hold the lock, so ErrMaybe can only
	// mean that our own Put worked. Either way the lock is now free.
	lk.ck.Put(lk.key, "", lk.version)
}
