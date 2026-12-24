package queue

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

func must(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}

func open(t *testing.T, p string) *Queue { t.Helper(); q, e := Open(p); must(t, e); return q }

func take(t *testing.T, q *Queue) Job { t.Helper(); j, e := q.Claim(); must(t, e); return j }

func TestScheduling(t *testing.T) {
	q := open(t, "")
	now := time.Unix(1, 0)
	q.now = func() time.Time { return now }
	r := Request{"x", "a", 2}
	must(t, q.Enqueue(r))
	must(t, q.Enqueue(r))
	if q.Enqueue(Request{"x", "b", 2}) != ErrConflict {
		t.Fatal("conflict")
	}
	must(t, q.Enqueue(Request{"y", "", 1}))
	x := take(t, q)
	if x.ID != "x" {
		t.Fatal(x)
	}
	must(t, q.Finish(x, errors.New("busy"), time.Minute))
	y := take(t, q)
	if y.ID != "y" {
		t.Fatal(y)
	}
	must(t, q.Finish(y, nil, 0))
	if _, e := q.Claim(); e != ErrEmpty {
		t.Fatal(e)
	}
	now = now.Add(time.Minute)
	z := take(t, q)
	if z.Attempt != 2 || z.LastError != "busy" {
		t.Fatal(z)
	}
	if q.Finish(x, nil, 0) != ErrStale {
		t.Fatal("late acknowledgement")
	}
	must(t, q.Finish(z, errors.New("failed"), 0))
	if q.Jobs()[0].State != Dead || len(q.Jobs()) != 2 {
		t.Fatal(q.Jobs())
	}
}

func TestRestart(t *testing.T) {
	p := filepath.Join(t.TempDir(), "q")
	q := open(t, p)
	for i, id := range []string{"a", "b", "c"} {
		must(t, q.Enqueue(Request{id, "", 1 + i}))
	}
	take(t, q)
	b := take(t, q)
	must(t, q.Finish(take(t, q), nil, 0))
	q = open(t, p)
	if q.Jobs()[0].State != Dead || q.Jobs()[2].State != Done {
		t.Fatal(q.Jobs())
	}
	j := take(t, q)
	if j.ID != "b" || j.Attempt != 2 || q.Finish(b, nil, 0) != ErrStale {
		t.Fatal(j)
	}
	must(t, q.Finish(j, nil, 0))
	if _, e := open(t, p).Claim(); e != ErrEmpty {
		t.Fatal(e)
	}
}

func TestConcurrentClaim(t *testing.T) {
	q := open(t, "")
	const n = 100
	for i := 0; i < n; i++ {
		must(t, q.Enqueue(Request{strconv.Itoa(i), "", 1}))
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, e := q.Claim()
				if e == ErrEmpty {
					return
				}
				if e != nil {
					t.Error(e)
					return
				}
				if e = q.Finish(j, nil, 0); e != nil {
					t.Error(e)
				}
			}
		}()
	}
	wg.Wait()
	for _, j := range q.Jobs() {
		if j.State != Done || j.Attempt != 1 {
			t.Fatal(j)
		}
	}
}

func TestWriteFailure(t *testing.T) {
	q := open(t, "")
	must(t, q.Enqueue(Request{"a", "", 1}))
	q.path = filepath.Join(t.TempDir(), "missing", "queue")
	if _, e := q.Claim(); e == nil || q.Jobs()[0].State != Pending {
		t.Fatal("failed claim leaked")
	}
}

func TestInvalid(t *testing.T) {
	q := open(t, "")
	if q.Enqueue(Request{}) == nil || q.Enqueue(Request{ID: "x"}) == nil {
		t.Fatal("invalid request accepted")
	}
	p := filepath.Join(t.TempDir(), "bad")
	for _, s := range []string{"{", "null", "[{}]"} {
		must(t, os.WriteFile(p, []byte(s), 0600))
		if _, e := Open(p); e == nil {
			t.Fatal(s)
		}
	}
}

func TestClaimIsolation(t *testing.T) {
	q := open(t, "")
	if q.Enqueue(Request{"bad", "\xff", 1}) == nil {
		t.Fatal("invalid UTF-8")
	}
	must(t, q.Enqueue(Request{"id", "original", 1}))
	j := take(t, q)
	j.Payload = "mutated"
	q.Jobs()[0].State = Dead
	if q.Finish(j, nil, -1) == nil {
		t.Fatal("negative delay")
	}
	must(t, q.Finish(j, nil, 0))
	if q.Jobs()[0].Payload != "original" || q.Finish(j, nil, 0) != ErrStale {
		t.Fatal(q.Jobs())
	}
}
