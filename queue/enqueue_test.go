package queue

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// Wait for all producers to reach the gate before releasing any of them.
// Each producer owns one result slot. Read the slots only after joining.
func enqueueRace(q *Queue, a, b Request) [32]error {
	var results [32]error
	var ready, done sync.WaitGroup
	ready.Add(len(results))
	done.Add(len(results))
	start := make(chan struct{})
	for i := range results {
		go func(i int) {
			defer done.Done()
			r := a
			if i%2 != 0 {
				r = b
			}
			ready.Done()
			<-start
			results[i] = q.Enqueue(r)
		}(i)
	}
	ready.Wait()
	close(start)
	done.Wait()
	return results
}

func onlyJob(t *testing.T, q *Queue) Job {
	t.Helper()
	jobs := q.Jobs()
	if len(jobs) != 1 {
		t.Fatalf("want one job, got %d", len(jobs))
	}
	return jobs[0]
}

func TestConcurrentEnqueue(t *testing.T) {
	a := Request{ID: "invoice", Payload: "blue", MaxAttempts: 2}
	for _, tc := range []struct {
		name      string
		other     Request
		successes int
	}{
		{"identical", a, 32},
		{"payload", Request{ID: a.ID, Payload: "green", MaxAttempts: 2}, 16},
		{"budget", Request{ID: a.ID, Payload: a.Payload, MaxAttempts: 3}, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "jobs.json")
			q := open(t, path)
			results := enqueueRace(q, a, tc.other)
			initial := onlyJob(t, q)
			q = open(t, path)
			saved := onlyJob(t, q)
			winner := saved.Request
			if (winner != a && winner != tc.other) || winner != initial.Request || saved.State != Pending || saved.Attempt != 0 || saved.Token != 0 {
				t.Fatalf("unexpected snapshot %+v (in memory %+v)", saved, initial)
			}
			successes := 0
			for i, err := range results {
				r := a
				if i%2 != 0 {
					r = tc.other
				}
				if r == winner {
					if err != nil {
						t.Fatalf("winner %d: %v", i, err)
					}
					successes++
				} else if err != ErrConflict {
					t.Fatalf("loser %d: want ErrConflict, got %v", i, err)
				}
			}
			if successes != tc.successes {
				t.Fatalf("got %d successes, want %d", successes, tc.successes)
			}
			must(t, q.Enqueue(winner))
			conflict := winner
			conflict.Payload = "changed"
			if err := q.Enqueue(conflict); err != ErrConflict {
				t.Fatalf("conflict after restart: %v", err)
			}
			if got := onlyJob(t, q); got != saved {
				t.Fatalf("replay mutated job %+v", got)
			}
			claim := take(t, q)
			if claim.Request != winner || claim.Attempt != 1 || claim.Token != 1 {
				t.Fatal(claim)
			}
			if _, err := q.Claim(); err != ErrEmpty {
				t.Fatalf("second claim: %v", err)
			}
			must(t, q.Finish(claim, nil, 0))
			if got := onlyJob(t, open(t, path)); got.Request != winner || got.State != Done || got.Attempt != 1 {
				t.Fatal(got)
			}
		})
	}
}

func TestConcurrentEnqueueDuringLeaseAndBackoff(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.json")
	q, now, claim := leased(t, path, 2)
	conflict := claim.Request
	conflict.MaxAttempts++
	replay := func() {
		t.Helper()
		before := onlyJob(t, q)
		for i, err := range enqueueRace(q, claim.Request, conflict) {
			if (i%2 == 0 && err != nil) || (i%2 != 0 && err != ErrConflict) {
				t.Fatalf("producer %d: %v", i, err)
			}
		}
		if got := onlyJob(t, q); got != before {
			t.Fatalf("replay changed %+v to %+v", before, got)
		}
		if _, err := q.Claim(); err != ErrEmpty {
			t.Fatalf("premature claim: %v", err)
		}
	}
	*now = now.Add(ttl / 2)
	_, err := q.Heartbeat(claim, ttl)
	must(t, err)
	replay()
	must(t, q.Finish(claim, errors.New("busy"), ttl))
	*now = now.Add(ttl / 2)
	replay()
	q = open(t, path)
	q.now = func() time.Time { return *now }
	if _, err = q.Claim(); err != ErrEmpty {
		t.Fatalf("backoff lost on restart: %v", err)
	}
	*now = now.Add(ttl / 2)
	retry := take(t, q)
	if retry.Request != claim.Request || retry.Attempt != 2 || retry.Token != 2 || retry.LastError != "busy" {
		t.Fatal(retry)
	}
	assertFenced(t, q, claim)
	must(t, q.Finish(retry, nil, 0))
}
