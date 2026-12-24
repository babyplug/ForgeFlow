package queue

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"testing"
	"time"
)

func ExampleFullJitter_Delay() {
	// Choose the midpoint deterministically for this example only.
	policy := FullJitter{Base: time.Second, Cap: 5 * time.Second, Uint64N: func(n uint64) uint64 { return n / 2 }}
	for attempt := 1; attempt <= 5; attempt++ {
		delay, err := policy.Delay(attempt)
		if err != nil {
			panic(err)
		}
		fmt.Println(attempt, delay)
	}
	// Output:
	// 1 500ms
	// 2 1s
	// 3 2s
	// 4 2.5s
	// 5 2.5s
}

func TestFullJitterBounds(t *testing.T) {
	for _, tc := range []struct {
		base, cap time.Duration
		attempt   int
		window    time.Duration
	}{
		{10, 35, 1, 10}, {10, 35, 2, 20}, {10, 35, 3, 35}, {10, 35, math.MaxInt, 35},
		{1, math.MaxInt64, 63, 1 << 62}, {1, math.MaxInt64, 64, math.MaxInt64},
		{1 << 62, math.MaxInt64, 2, math.MaxInt64}, {math.MaxInt64, math.MaxInt64, 1, math.MaxInt64},
	} {
		for _, want := range []time.Duration{0, tc.window / 2, tc.window} {
			calls := 0
			p := FullJitter{Base: tc.base, Cap: tc.cap, Uint64N: func(n uint64) uint64 {
				calls++
				if n != uint64(tc.window)+1 {
					t.Fatalf("%+v: bound %d", tc, n)
				}
				return uint64(want)
			}}
			got, err := p.Delay(tc.attempt)
			if err != nil || calls != 1 || got != want {
				t.Fatalf("%+v: got %v want %v calls %d err %v", tc, got, want, calls, err)
			}
		}
	}
	// The default generator must accept a bound of 2^63.
	p := FullJitter{Base: 1, Cap: math.MaxInt64}
	if got, err := p.Delay(math.MaxInt); err != nil || got < 0 {
		t.Fatal(got, err)
	}
}

func TestFullJitterInvalid(t *testing.T) {
	for _, p := range []FullJitter{{}, {Base: -1, Cap: 10}, {Base: 1, Cap: -1}, {Base: 3, Cap: 2}} {
		if _, err := p.Delay(1); err == nil {
			t.Fatal(p)
		}
	}
	p := FullJitter{Base: 1, Cap: 5, Uint64N: func(n uint64) uint64 { t.Fatal("unexpected draw"); return 0 }}
	for _, a := range []int{math.MinInt, -1, 0} {
		if _, err := p.Delay(a); err == nil {
			t.Fatal(a)
		}
	}
	q := open(t, "")
	h := func(context.Context, Job) error { return nil }
	opt := workerConfig()
	if _, err := q.StartWorkerWithBackoff(context.Background(), opt, p, h); err == nil {
		t.Fatal("mixed policies")
	}
	opt.RetryDelay = 0
	if _, err := q.StartWorkerWithBackoff(context.Background(), opt, FullJitter{}, h); err == nil {
		t.Fatal("invalid policy")
	}
}

// Drain a single attempt so the test can inspect the committed deadline
// without polling or sleeping. The worker performs the real acknowledgement.
func backoffAttempt(t *testing.T, q *Queue, p FullJitter, cause error) error {
	t.Helper()
	opt := workerConfig()
	opt.RetryDelay = 0
	started, release := make(chan struct{}), make(chan struct{})
	w, err := q.StartWorkerWithBackoff(context.Background(), opt, p, func(context.Context, Job) error {
		close(started)
		<-release
		return cause
	})
	must(t, err)
	await(t, started)
	drained := drainWorker(t, w)
	close(release)
	return await(t, drained)
}

func TestBackoffDeadlineSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs")
	now := time.Unix(123, 0).UTC()
	reopen := func() *Queue { q := open(t, path); q.now = func() time.Time { return now }; return q }
	q := reopen()
	must(t, q.Enqueue(Request{ID: "a", MaxAttempts: 3}))
	var bounds []uint64
	p := FullJitter{Base: 10, Cap: 17, Uint64N: func(n uint64) uint64 {
		bounds = append(bounds, n)
		return n - 3
	}}
	for i, want := range []time.Duration{8, 15} {
		must(t, backoffAttempt(t, q, p, errors.New("busy")))
		deadline := now.Add(want)
		for pass := 0; pass < 3; pass++ {
			j := onlyJob(t, q)
			if j.State != Pending || !j.ReadyAt.Equal(deadline) || j.Attempt != i+1 || j.Token != i+1 || j.LastError != "busy" {
				t.Fatal(j)
			}
			if pass < 2 {
				q = reopen()
			}
		}
		now = deadline.Add(-time.Nanosecond)
		if _, err := q.Claim(); err != ErrEmpty {
			t.Fatalf("early retry: %v", err)
		}
		now = deadline
	}
	must(t, backoffAttempt(t, q, p, errors.New("spent")))
	if len(bounds) != 2 || bounds[0] != 11 || bounds[1] != 18 {
		t.Fatal(bounds)
	}
	if j := onlyJob(t, reopen()); j.State != Dead || j.Attempt != 3 || !j.ReadyAt.Equal(now) || j.LastError != "spent" {
		t.Fatal(j)
	}
}

func TestBackoffSuccessAndImmediateRetry(t *testing.T) {
	q := open(t, "")
	now := time.Unix(100, 0)
	q.now = func() time.Time { return now }
	must(t, q.Enqueue(task("a").Request))
	calls := 0
	p := FullJitter{Base: 1, Cap: 2, Uint64N: func(uint64) uint64 { calls++; return 0 }}
	must(t, backoffAttempt(t, q, p, errors.New("busy")))
	must(t, backoffAttempt(t, q, p, nil))
	if j := onlyJob(t, q); calls != 1 || j.State != Done || j.Attempt != 2 {
		t.Fatal(calls, j)
	}
}

func TestBackoffInvalidDrawRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs")
	q := open(t, path)
	must(t, q.Enqueue(task("a").Request))
	p := FullJitter{Base: 1, Cap: 2, Uint64N: func(n uint64) uint64 { return n }}
	if err := backoffAttempt(t, q, p, errors.New("busy")); err == nil {
		t.Fatal("accepted out-of-range draw")
	}
	old := onlyJob(t, q)
	if old.State != Running {
		t.Fatal(old)
	}
	q = open(t, path)
	next := take(t, q)
	if next.Token != 2 || next.LastError != "interrupted" {
		t.Fatal(next)
	}
	assertFenced(t, q, old)
}

func TestBackoffReassignmentDuringDraw(t *testing.T) {
	q := open(t, "")
	now := time.Unix(100, 0)
	q.now = func() time.Time { return now }
	must(t, q.Enqueue(task("a").Request))
	opt := workerConfig()
	opt.RetryDelay = 0
	entered, release := make(chan struct{}), make(chan struct{})
	p := FullJitter{Base: 1, Cap: 2, Uint64N: func(uint64) uint64 {
		close(entered)
		<-release
		return 1
	}}
	w, err := q.StartWorkerWithBackoff(context.Background(), opt, p, func(context.Context, Job) error { return errors.New("busy") })
	must(t, err)
	await(t, entered)
	now = now.Add(opt.TTL)
	next, err := q.ClaimFor("beta", ttl)
	must(t, err)
	close(release)
	await(t, w.done)
	if err = w.Wait(); err != ErrStale || onlyJob(t, q) != next {
		t.Fatal(err, q.Jobs())
	}
	must(t, q.Finish(next, nil, 0))
}
