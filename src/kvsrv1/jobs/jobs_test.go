package jobs

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"6.5840/kvsrv1"
)

// A worker stalls past its lease, another takes over, then the first wakes up
// and tries to save its stale result.
func TestSlowWorkerCannotOverwrite(t *testing.T) {
	ts := kvsrv.MakeTestKV(t, true)
	defer ts.Cleanup()
	ts.Begin("Jobs: slow worker is fenced off")

	slow := TryClaim(ts.MakeClerk(), "run-1", 100*time.Millisecond)
	if slow == nil {
		t.Fatal("could not claim a new job")
	}
	ck := ts.MakeClerk()
	if TryClaim(ck, "run-1", time.Minute) != nil {
		t.Fatal("claimed a job that is already claimed")
	}

	time.Sleep(200 * time.Millisecond)
	fast := TryClaim(ck, "run-1", time.Minute)
	if fast == nil {
		t.Fatal("could not claim an expired job")
	}

	if slow.Renew(time.Minute) || slow.Finish("stale") {
		t.Fatal("a worker that lost its claim could still write")
	}
	if !fast.Finish("good") {
		t.Fatal("the current holder could not finish")
	}
	if slow.Finish("stale") {
		t.Fatal("a finished job was overwritten")
	}
	if r, done := Result(ck, "run-1"); !done || r != "good" {
		t.Fatalf("result %q done %v", r, done)
	}
}

func TestRenewKeepsClaim(t *testing.T) {
	ts := kvsrv.MakeTestKV(t, true)
	defer ts.Cleanup()
	ts.Begin("Jobs: renewing keeps a long job")

	const lease = 500 * time.Millisecond
	c := TryClaim(ts.MakeClerk(), "run-1", lease)
	other := ts.MakeClerk()
	for i := 0; i < 8; i++ { // twice as long as one lease
		time.Sleep(lease / 4)
		if !c.Renew(lease) {
			t.Fatal("lost the claim despite renewing")
		}
		if TryClaim(other, "run-1", lease) != nil {
			t.Fatal("another worker took a renewed job")
		}
	}
	if !c.Finish("ok") {
		t.Fatal("could not finish")
	}
}

// Workers share jobs over a network that drops and delays messages, and
// sometimes abandon a job. Each job must be finished exactly once.
func TestManyWorkersUnreliable(t *testing.T) {
	const NWORKER, NJOB = 5, 10
	ts := kvsrv.MakeTestKV(t, false)
	defer ts.Cleanup()
	ts.Begin("Jobs: many workers, unreliable network")

	var finished [NJOB]atomic.Int32
	var wg sync.WaitGroup
	for w := 0; w < NWORKER; w++ {
		ck := ts.MakeClerk()
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for left := true; left; {
				left = false
				for j := 0; j < NJOB; j++ {
					job := fmt.Sprintf("job-%d", j)
					if _, done := Result(ck, job); done {
						continue
					}
					left = true
					c := TryClaim(ck, job, time.Second)
					if c == nil || rand.Intn(4) == 0 {
						continue // busy, or we "crash" while holding the claim
					}
					if c.Finish(fmt.Sprintf("worker-%d", w)) {
						finished[j].Add(1)
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
		}(w)
	}
	wg.Wait()

	for j := range finished {
		if n := finished[j].Load(); n != 1 {
			t.Errorf("job %d finished %d times", j, n)
		}
	}
}
