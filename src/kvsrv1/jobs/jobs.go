// Package jobs lets many workers share a list of jobs, such as training runs
// or eval shards, using nothing but the versioned k/v server.
//
// A plain lock isn't enough for this: if the holder dies, the lock is stuck
// for good. So a claim expires unless it is renewed. That brings a new
// danger, a worker that was only slow and wakes up after its job was given
// away. The key's version protects against it: every claim, renewal and
// result moves the version on, so a write from a worker that lost its claim
// is always refused.
package jobs

import (
	"encoding/json"
	"log"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
)

// record is what the k/v server stores for a job, as JSON.
type record struct {
	Owner   string // random, so that every claim is distinguishable
	Expires time.Time
	Done    bool
	Result  string
}

// Claim is the right to work on one job, until it expires.
type Claim struct {
	ck      kvtest.IKVClerk
	job     string
	owner   string
	version rpc.Tversion // the version we wrote; also called a fencing token
}

// TryClaim takes the job if it is new, or if its last claim has expired.
// It returns nil if the job is finished or another worker has it.
//
// Expiry compares clocks on different machines, which may disagree. That can
// waste work by handing a job out early, but it can't let two workers both
// record a result, because only the version decides that.
func TryClaim(ck kvtest.IKVClerk, job string, lease time.Duration) *Claim {
	old, version, found := read(ck, job)
	if found && (old.Done || time.Now().Before(old.Expires)) {
		return nil
	}
	c := &Claim{ck: ck, job: job, owner: kvtest.RandValue(16), version: version}
	if !c.write(record{Owner: c.owner, Expires: time.Now().Add(lease)}) {
		return nil // another worker got there first
	}
	return c
}

// Renew extends the claim. Long jobs should call it well before the lease
// runs out. If it returns false the claim is lost and the worker should stop.
func (c *Claim) Renew(lease time.Duration) bool {
	return c.write(record{Owner: c.owner, Expires: time.Now().Add(lease)})
}

// Finish records the result. If it returns false the claim was lost, and
// this worker's result was not recorded.
func (c *Claim) Finish(result string) bool {
	return c.write(record{Owner: c.owner, Done: true, Result: result})
}

// Result returns a job's result, if it is finished.
func Result(ck kvtest.IKVClerk, job string) (string, bool) {
	r, _, _ := read(ck, job)
	return r.Result, r.Done
}

// write replaces the record only if nobody has touched it since our last
// look, and reports whether it did.
func (c *Claim) write(r record) bool {
	b, err := json.Marshal(r)
	if err != nil {
		log.Fatalf("jobs: %v", err)
	}
	switch c.ck.Put(c.job, string(b), c.version) {
	case rpc.OK:
	case rpc.ErrMaybe:
		// Did our write land? Owner is unique, so if the next version holds
		// exactly our record, it did.
		value, version, _ := c.ck.Get(c.job)
		if version != c.version+1 || value != string(b) {
			return false
		}
	default:
		return false
	}
	c.version++
	return true
}

func read(ck kvtest.IKVClerk, job string) (r record, version rpc.Tversion, found bool) {
	value, version, err := ck.Get(job)
	if err == rpc.ErrNoKey {
		return record{}, 0, false
	}
	if err := json.Unmarshal([]byte(value), &r); err != nil {
		log.Fatalf("jobs: %q does not hold a job: %v", job, err)
	}
	return r, version, true
}
