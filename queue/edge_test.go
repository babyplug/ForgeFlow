package queue

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestRetryOrderAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs")
	q := open(t, path)
	now := time.Unix(100, 0).UTC()
	clock := func() time.Time { return now }
	q.now = clock
	must(t, q.Enqueue(Request{"a", "", 2}))
	must(t, q.Finish(take(t, q), errors.New("busy"), time.Minute))
	must(t, q.Enqueue(Request{"b", "", 1}))
	q = open(t, path)
	q.now = clock
	now = now.Add(time.Minute)
	// Both jobs are ready at the deadline, but b has the earlier ReadyAt.
	if got := q.Jobs()[0].ReadyAt; !got.Equal(now) {
		t.Fatal(got)
	}
	b := take(t, q)
	if b.ID != "b" {
		t.Fatalf("expected b before retried a, got %+v", b)
	}
	must(t, q.Finish(b, nil, 0))
	a := take(t, q)
	if a.ID != "a" || a.Attempt != 2 || a.LastError != "busy" {
		t.Fatal(a)
	}
	must(t, q.Finish(a, nil, 0))
	if got := open(t, path).Jobs()[0]; got.State != Done || got.LastError != "" {
		t.Fatal(got)
	}
}

func TestTerminalReplay(t *testing.T) {
	for _, state := range []State{Done, Dead} {
		t.Run(string(state), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "jobs")
			q := open(t, path)
			r := Request{"a", "original", 1}
			must(t, q.Enqueue(r))
			var cause error
			if state == Dead {
				cause = errors.New("failed")
			}
			must(t, q.Finish(take(t, q), cause, 0))
			q = open(t, path)
			before := q.Jobs()
			must(t, q.Enqueue(r))
			if err := q.Enqueue(Request{"a", "original", 2}); err != ErrConflict {
				t.Fatal(err)
			}
			if _, err := q.Claim(); err != ErrEmpty {
				t.Fatal(err)
			}
			if before[0].State != state || !reflect.DeepEqual(before, q.Jobs()) {
				t.Fatal(q.Jobs())
			}
		})
	}
}

func TestFailedRenameRollback(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "jobs")
	q := open(t, path)
	must(t, q.Enqueue(Request{"a", "", 1}))
	claim := take(t, q)
	before := q.Jobs()
	// A directory destination forces rename to fail even as root.
	q.path = filepath.Join(dir, "blocked")
	must(t, os.Mkdir(q.path, 0700))
	if q.Enqueue(Request{"b", "", 1}) == nil {
		t.Fatal("enqueue succeeded")
	}
	if q.Finish(claim, nil, 0) == nil {
		t.Fatal("finish succeeded")
	}
	if !reflect.DeepEqual(before, q.Jobs()) {
		t.Fatal(q.Jobs())
	}
	matches, err := filepath.Glob(filepath.Join(dir, ".forgeflow-*"))
	must(t, err)
	if len(matches) > 0 {
		t.Fatal(matches)
	}
	q.path = path
	must(t, q.Finish(claim, nil, 0))
	if got := open(t, path).Jobs(); len(got) != 1 || got[0].State != Done {
		t.Fatal(got)
	}
}

func TestRejectInvalidSnapshotWithoutRewrite(t *testing.T) {
	running := Job{Request: Request{"first", "", 2}, State: Running, Attempt: 1}
	for _, tc := range []struct {
		name, id string
		state    State
		attempt  int
	}{
		{"duplicate", "first", Pending, 0}, {"unknown", "b", "other", 1}, {"negative", "b", Pending, -1},
		{"overBudget", "b", Done, 3}, {"spent", "b", Pending, 2}, {"neverStarted", "b", Running, 0},
		{"prematureDone", "b", Done, 0}, {"prematureDead", "b", Dead, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "jobs")
			bad := Job{Request: Request{tc.id, "", 2}, State: tc.state, Attempt: tc.attempt}
			data, err := json.Marshal([]Job{running, bad})
			must(t, err)
			must(t, os.WriteFile(path, data, 0600))
			if _, err := Open(path); err == nil {
				t.Fatal("accepted invalid snapshot")
			}
			after, err := os.ReadFile(path)
			must(t, err)
			if !bytes.Equal(data, after) {
				t.Fatal("partially recovered invalid snapshot")
			}
		})
	}
}

func TestConcurrentFinish(t *testing.T) {
	q := open(t, "")
	must(t, q.Enqueue(Request{"a", "", 2}))
	claim := take(t, q)
	start := make(chan struct{})
	results := make(chan error, 16)
	for i := 0; i < cap(results); i++ {
		go func() { <-start; results <- q.Finish(claim, nil, 0) }()
	}
	close(start)
	wins := 0
	for i := 0; i < cap(results); i++ {
		switch err := <-results; err {
		case nil:
			wins++
		case ErrStale:
		default:
			t.Fatal(err)
		}
	}
	if wins != 1 || q.Jobs()[0].State != Done {
		t.Fatalf("wins=%d jobs=%v", wins, q.Jobs())
	}
}
