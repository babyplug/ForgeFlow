package queue

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// Each round starts together and joins before the fake clock can move.
// Completion order and the identity of the winning worker are unconstrained.
func raceRound(t *testing.T, n int, fn func(int) error) {
	t.Helper()
	start := make(chan struct{})
	results := make(chan error, n)
	for i := 0; i < n; i++ {
		go func(i int) { <-start; results <- fn(i) }(i)
	}
	close(start)
	for i := 0; i < n; i++ {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

func TestMixedLiveAndAbandonedWorkers(t *testing.T) {
	const n = 8
	p := filepath.Join(t.TempDir(), "jobs")
	q := open(t, p)
	now := time.Unix(1000, 0).UTC()
	q.now = func() time.Time { return now }
	for i := 0; i < n; i++ {
		must(t, q.Enqueue(Request{ID: fmt.Sprint(i), MaxAttempts: 2}))
	}
	var first [n]Job
	raceRound(t, n, func(i int) error {
		j, err := q.ClaimFor(fmt.Sprintf("worker-%d", i), ttl)
		first[i] = j
		return err
	})
	abandoned := map[string]Job{}
	for i, j := range first {
		if i%2 == 1 {
			abandoned[j.ID] = j
		}
	}
	now = now.Add(ttl / 2)
	raceRound(t, n, func(i int) error {
		if i%2 == 0 {
			end, err := q.Heartbeat(first[i], ttl)
			if err != nil || !end.Equal(now.Add(ttl)) {
				return fmt.Errorf("renewal %d: %v %v", i, end, err)
			}
		} else if _, err := q.ClaimFor("standby", ttl); err != ErrEmpty {
			return fmt.Errorf("early claim: %v", err)
		}
		return nil
	})
	now = now.Add(ttl / 2)
	var recovered [n / 2]Job
	raceRound(t, n, func(i int) error {
		if i%2 == 0 {
			_, err := q.Heartbeat(first[i], ttl)
			return err
		}
		j, err := q.ClaimFor(fmt.Sprintf("backup-%d", i), ttl)
		if err != nil {
			return err
		}
		if old, ok := abandoned[j.ID]; !ok || j.Token != old.Token+1 || j.LastError != "lease expired" {
			return fmt.Errorf("bad takeover %+v", j)
		}
		recovered[i/2] = j
		return nil
	})
	raceRound(t, n+n/2, func(i int) error {
		if i >= n {
			return q.Finish(recovered[i-n], nil, 0)
		}
		if i%2 == 0 {
			return q.Finish(first[i], nil, 0)
		}
		if err := q.Finish(first[i], errors.New("late failure"), time.Hour); err != ErrStale {
			return fmt.Errorf("late retry: %v", err)
		}
		return nil
	})
	jobs := open(t, p).Jobs()
	if len(jobs) != n {
		t.Fatal(jobs)
	}
	for _, j := range jobs {
		want := 1
		if _, ok := abandoned[j.ID]; ok {
			want = 2
		}
		if j.State != Done || j.Attempt != want || j.LastError != "" {
			t.Fatal(j)
		}
	}
}

func TestMixedSweepRollback(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q, now, _ := leased(t, p, 2)
	for _, id := range []string{"spent", "healthy"} {
		must(t, q.Enqueue(Request{ID: id, MaxAttempts: 1}))
		d := ttl
		if id == "healthy" {
			d *= 2
		}
		_, err := q.ClaimFor(id, d)
		must(t, err)
	}
	*now = now.Add(ttl)
	before := q.Jobs()

	// Force a rename error at the actual snapshot path, then restore it.
	must(t, os.Rename(p, p+".bak"))
	must(t, os.Mkdir(p, 0700))
	if n, err := q.RecoverExpired(); err == nil || n != 0 {
		t.Fatal(n, err)
	}
	if !reflect.DeepEqual(before, q.Jobs()) {
		t.Fatal("partial sweep")
	}
	must(t, os.Remove(p))
	must(t, os.Rename(p+".bak", p))
	if n, err := q.RecoverExpired(); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	got := q.Jobs()
	if got[0].State != Pending || got[1].State != Dead || got[2] != before[2] {
		t.Fatal(got)
	}
	after, err := os.ReadFile(p)
	must(t, err)
	var persisted []Job
	must(t, json.Unmarshal(after, &persisted))
	if !reflect.DeepEqual(got, persisted) {
		t.Fatal("incomplete sweep on disk", persisted)
	}
	must(t, q.Finish(before[2], nil, 0))
	retry := take(t, q)
	if retry.ID != "job" || retry.Token != 2 {
		t.Fatal(retry)
	}
	must(t, q.Finish(retry, nil, 0))
	final := open(t, p).Jobs()
	if final[0].State != Done || final[1].State != Dead || final[2].State != Done {
		t.Fatal(final)
	}
}

// A malformed second lease must not cause partial recovery of the first.
func TestCorruptLeaseBlocksRestart(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q, _, first := leased(t, p, 2)
	must(t, q.Enqueue(Request{ID: "other", MaxAttempts: 2}))
	second, err := q.ClaimFor("other-worker", ttl)
	must(t, err)
	second.LeaseUntil = time.Time{}
	raw, err := json.Marshal([]Job{first, second})
	must(t, err)
	must(t, os.WriteFile(p, raw, 0600))
	if _, err = Open(p); err == nil {
		t.Fatal("accepted lease without deadline")
	}
	after, err := os.ReadFile(p)
	must(t, err)
	if !reflect.DeepEqual(raw, after) {
		t.Fatal("rewrote corrupt snapshot")
	}
}
