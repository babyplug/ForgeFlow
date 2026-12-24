package queue

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func task(id string, deps ...string) Step { return Step{Request{id, "", 2}, deps} }
func phases(t *testing.T, q *Queue, want ...string) {
	t.Helper()
	got := []string{}
	for _, r := range q.Dashboard() {
		got = append(got, r.Phase)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestWorkflowValidation(t *testing.T) {
	q := open(t, "")
	cases := [][]Step{
		nil, {task("")}, {task("a"), task("a")}, {task("a", "missing")},
		{task("a", "a")}, {task("root"), task("a", "b"), task("b", "c"), task("c", "a")},
		{task("a"), task("b", "a", "a")},
	}
	for i, steps := range cases {
		if err := q.Submit("flow", steps); !errors.Is(err, ErrWorkflow) || len(q.Jobs()) != 0 {
			t.Fatal(i, err, q.Jobs())
		}
	}
	must(t, q.Submit("one", []Step{task("root")}))
	if err := q.Submit("two", []Step{task("b", "root")}); !errors.Is(err, ErrWorkflow) {
		t.Fatal(err)
	}
	if err := q.Submit("two", []Step{task("root")}); err != ErrConflict {
		t.Fatal(err)
	}
	if err := q.Enqueue(task("root").Request); err != ErrConflict {
		t.Fatal(err)
	}
}

func TestDiamondOrderAndReplay(t *testing.T) {
	q := open(t, "")
	steps := []Step{task("end", "right", "left"), task("left", "root"), task("right", "root"), task("root")}
	must(t, q.Submit("flow", steps))
	steps[0].DependsOn[0] = "bad"
	q.Dashboard()[0].BlockedBy[0] = "bad"
	phases(t, q, "blocked", "blocked", "blocked", "ready")
	root := take(t, q)
	if root.ID != "root" {
		t.Fatal(root)
	}
	if _, err := q.Claim(); err != ErrEmpty {
		t.Fatal(err)
	}
	must(t, q.Finish(root, nil, 0))
	left, right := take(t, q), take(t, q)
	if left.ID != "left" || right.ID != "right" {
		t.Fatal(left, right)
	}
	must(t, q.Finish(right, nil, 0))
	if _, err := q.Claim(); err != ErrEmpty {
		t.Fatal(err)
	}
	must(t, q.Finish(left, nil, 0))
	must(t, q.Finish(take(t, q), nil, 0))
	steps[0] = task("end", "left", "right")
	must(t, q.Submit("flow", steps))
	phases(t, q, "completed", "completed", "completed", "completed")
	steps[0] = task("end", "right")
	if err := q.Submit("flow", steps); err != ErrConflict {
		t.Fatal(err)
	}
}

func TestDelayedAndFailedBranch(t *testing.T) {
	q := open(t, "")
	now := time.Unix(100, 0)
	q.now = func() time.Time { return now }
	must(t, q.Submit("f", []Step{task("a"), task("b", "a"), task("c", "b"), task("d")}))
	must(t, q.Finish(take(t, q), errors.New("busy"), ttl))
	phases(t, q, "delayed", "blocked", "blocked", "ready")
	must(t, q.Finish(take(t, q), nil, 0))
	now = now.Add(ttl)
	must(t, q.Finish(take(t, q), errors.New("spent"), 0))
	phases(t, q, "failed", "blocked", "blocked", "completed")
	if _, e := q.Claim(); e != ErrEmpty {
		t.Fatal(e)
	}
	for _, r := range q.Dashboard()[1:3] {
		if r.FailedAncestor != "a" || r.Attempt != 0 {
			t.Fatal(r)
		}
	}
}

func TestWorkflowRestartAndFence(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q := open(t, p)
	must(t, q.Enqueue(task("legacy").Request))
	must(t, q.Finish(take(t, q), nil, 0))
	q = open(t, p)
	steps := []Step{task("a"), task("b", "a")}
	must(t, q.Submit("flow", steps))
	old := take(t, q)
	must(t, q.Finish(old, nil, 0))
	orphan := take(t, q)
	_, err := q.Heartbeat(orphan, time.Minute)
	must(t, err)
	q = open(t, p)
	must(t, q.Submit("flow", steps))
	phases(t, q, "completed", "completed", "ready")
	fresh := take(t, q)
	if fresh.ID != "b" || fresh.Token != 2 {
		t.Fatal(fresh)
	}
	assertFenced(t, q, orphan)
	must(t, q.Finish(fresh, nil, 0))
	q = open(t, p)
	must(t, q.Submit("flow", steps))
	phases(t, q, "completed", "completed", "completed")
}

func TestWorkflowExpiredParent(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q := open(t, p)
	now := time.Unix(100, 0).UTC()
	q.now = func() time.Time { return now }
	must(t, q.Submit("flow", []Step{task("a"), task("b", "a")}))
	old, e := q.ClaimFor("alpha", ttl)
	must(t, e)
	now = now.Add(ttl)
	phases(t, q, "expired", "blocked")
	next := take(t, q)
	assertFenced(t, q, old)
	if next.ID != "a" || next.Token != 2 {
		t.Fatal(next)
	}
	phases(t, q, "running", "blocked")
	q = open(t, p)
	phases(t, q, "failed", "blocked")
	if _, e = q.Claim(); e != ErrEmpty {
		t.Fatal(e)
	}
}

func TestWorkflowSaveFailure(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q := open(t, p)
	must(t, q.Submit("one", []Step{task("a"), task("b", "a")}))
	j := take(t, q)
	q.path = filepath.Dir(p)
	if q.Submit("two", []Step{task("x")}) == nil || q.Finish(j, nil, 0) == nil {
		t.Fatal("expected write errors")
	}
	phases(t, q, "running", "blocked")
	q.path = p
	must(t, q.Submit("two", []Step{task("x")}))
	must(t, q.Finish(j, nil, 0))
	phases(t, open(t, p), "completed", "ready", "ready")
}

func TestInvalidGraphOnDisk(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q := open(t, p)
	must(t, q.Submit("one", []Step{task("a"), task("b", "a")}))
	take(t, q)
	var s snapshot
	data, e := os.ReadFile(p)
	must(t, e)
	must(t, json.Unmarshal(data, &s))
	s.Workflows["one"][1].DependsOn = []string{"missing"}
	data, e = json.Marshal(s)
	must(t, e)
	must(t, os.WriteFile(p, data, 0600))
	if _, e = Open(p); !errors.Is(e, ErrWorkflow) {
		t.Fatal(e)
	}
	after, e := os.ReadFile(p)
	must(t, e)
	if !bytes.Equal(data, after) {
		t.Fatal("rewrote invalid snapshot")
	}
}

func TestConcurrentJoin(t *testing.T) {
	q := open(t, "")
	steps := []Step{task("a"), task("b"), task("join", "a", "b")}
	raceRound(t, 16, func(i int) error { return q.Submit("one", steps) })
	a, b := take(t, q), take(t, q)
	raceRound(t, 18, func(i int) error {
		if i == 0 {
			return q.Finish(a, nil, 0)
		}
		if i == 1 {
			return q.Finish(b, nil, 0)
		}
		r := q.Dashboard()
		if r[2].Phase == "ready" && (r[0].Phase != "completed" || r[1].Phase != "completed") {
			return fmt.Errorf("early join %v", r)
		}
		return nil
	})
	wins := make(chan Job, 16)
	raceRound(t, 16, func(i int) error {
		j, err := q.ClaimFor(fmt.Sprint(i), ttl)
		if err == ErrEmpty {
			return nil
		}
		if err == nil {
			wins <- j
		}
		return err
	})
	if len(wins) != 1 {
		t.Fatal(len(wins))
	}
	j := <-wins
	if j.ID != "join" || j.Token != 1 {
		t.Fatal(j)
	}
	must(t, q.Finish(j, nil, 0))
}

func TestWorkflowRetryReleasesAfterRestart(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q := open(t, p)
	now := time.Unix(100, 0).UTC()
	q.now = func() time.Time { return now }
	must(t, q.Submit("one", []Step{task("a"), task("b", "a")}))
	old := take(t, q)
	must(t, q.Finish(old, errors.New("busy"), ttl))
	q = open(t, p)
	q.now = func() time.Time { return now }
	if _, err := q.Claim(); err != ErrEmpty {
		t.Fatal(err)
	}
	now = now.Add(ttl)
	j := take(t, q)
	assertFenced(t, q, old)
	must(t, q.Finish(j, nil, 0))
	phases(t, q, "completed", "ready")
	if child := take(t, q); child.ID != "b" || child.Token != 1 {
		t.Fatal(child)
	}
}
