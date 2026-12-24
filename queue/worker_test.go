package queue

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func workerConfig() WorkerOptions {
	return WorkerOptions{Name: "alpha", TTL: ttl, PollInterval: time.Hour, RetryDelay: time.Minute}
}

// No sleeps. The watchdog only bounds a broken test.
func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not signal")
		var zero T
		return zero
	}
}

func drainWorker(t *testing.T, w *Worker) <-chan error {
	t.Helper()
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	go func() { result <- w.Shutdown(ctx) }()
	await(t, w.Stopping())
	return result
}

func TestWorkerIdleShutdown(t *testing.T) {
	q := open(t, "")
	polling := make(chan struct{})
	stopped := make(chan struct{})
	w, e := q.startWorker(context.Background(), workerConfig(), func(context.Context, Job) error {
		t.Error("unexpected handler")
		return nil
	}, func(d time.Duration) (<-chan time.Time, func()) {
		close(polling)
		return nil, func() { close(stopped) }
	})
	must(t, e)
	await(t, polling)
	must(t, await(t, drainWorker(t, w)))
	await(t, stopped)
	must(t, w.Shutdown(context.Background()))
}

func TestWorkerStopRacingClaim(t *testing.T) {
	q := open(t, "")
	must(t, q.Enqueue(task("job").Request))
	scanning, resume := make(chan struct{}), make(chan struct{})
	q.now = func() time.Time { close(scanning); <-resume; return time.Unix(100, 0) }
	w, e := q.StartWorker(context.Background(), workerConfig(), func(context.Context, Job) error {
		t.Error("claimed after stop")
		return nil
	})
	must(t, e)
	await(t, scanning)
	drained := drainWorker(t, w)
	close(resume)
	must(t, await(t, drained))
	if j := onlyJob(t, q); j.State != Pending || j.Attempt != 0 {
		t.Fatal(j)
	}
}

func TestWorkerDrainWorkflow(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q := open(t, p)
	now := time.Unix(100, 0)
	q.now = func() time.Time { return now }
	must(t, q.Submit("flow", []Step{task("a"), task("b", "a")}))
	started := make(chan Job, 2)
	release := make(chan struct{})
	beat := make(chan time.Time)
	w, e := q.startWorker(context.Background(), workerConfig(), func(ctx context.Context, j Job) error {
		started <- j
		select {
		case <-release:
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}, func(d time.Duration) (<-chan time.Time, func()) { return beat, func() {} })
	must(t, e)
	j := await(t, started)
	drained := drainWorker(t, w)
	now = now.Add(ttl / 2)
	// The second tick is accepted only after the first renewal commits.
	for i := 0; i < 2; i++ {
		select {
		case beat <- now:
		case <-time.After(5 * time.Second):
			t.Fatal("drain stopped renewing")
		}
	}
	if got := q.Jobs()[0]; !got.LeaseUntil.Equal(now.Add(ttl)) || got.Token != j.Token {
		t.Fatal(got)
	}
	close(release)
	must(t, await(t, drained))
	must(t, w.Wait())
	if len(started) != 0 {
		t.Fatal("second handler ran")
	}
	phases(t, open(t, p), "completed", "ready")
}

func TestWorkerTimeoutLateSuccess(t *testing.T) {
	q := open(t, "")
	now := time.Unix(100, 0)
	q.now = func() time.Time { return now }
	must(t, q.Enqueue(task("a").Request))
	started := make(chan Job, 1)
	release, canceled, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stopped := make(chan struct{})
	w, e := q.startWorker(context.Background(), workerConfig(), func(ctx context.Context, j Job) error {
		defer close(returned)
		started <- j
		<-ctx.Done()
		close(canceled)
		<-release // deliberately ignore cancellation and eventually report success
		return nil
	}, func(time.Duration) (<-chan time.Time, func()) { return nil, func() { close(stopped) } })
	must(t, e)
	old := await(t, started)
	first := drainWorker(t, w)
	deadline, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	if err := w.Shutdown(deadline); err != context.DeadlineExceeded {
		t.Fatal(err)
	}
	await(t, canceled)
	if err := await(t, first); err != context.DeadlineExceeded {
		t.Fatal(err)
	}
	await(t, stopped)
	if j := onlyJob(t, q); j != old {
		t.Fatal(j)
	}
	now = old.LeaseUntil
	next, e := q.ClaimFor("beta", ttl)
	must(t, e)
	close(release)
	await(t, returned)
	assertFenced(t, q, old)
	if next.Token != 2 || onlyJob(t, q) != next {
		t.Fatal(next)
	}
	must(t, q.Finish(next, nil, 0))
}

func TestWorkerAbortDuringHeartbeat(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs")
	q := open(t, p)
	must(t, q.Enqueue(task("job").Request))
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan Job, 1)
	beat := make(chan time.Time)
	w, e := q.startWorker(parent, workerConfig(), func(ctx context.Context, j Job) error {
		started <- j
		<-ctx.Done()
		return nil
	}, func(time.Duration) (<-chan time.Time, func()) { return beat, func() {} })
	must(t, e)
	old := await(t, started)
	q.mu.Lock()
	// Cancel with renewal already selected but still waiting for the lock.
	select {
	case beat <- time.Time{}:
	case <-time.After(5 * time.Second):
		q.mu.Unlock()
		t.Fatal("no heartbeat")
	}
	cancel()
	q.mu.Unlock()
	await(t, w.done)
	if w.Wait() != context.Canceled || onlyJob(t, q) != old {
		t.Fatal("renewed or acknowledged after abort")
	}
	q = open(t, p)
	next := take(t, q)
	if next.Token != 2 || next.LastError != "interrupted" {
		t.Fatal(next)
	}
	assertFenced(t, q, old)
	must(t, q.Finish(next, nil, 0))
}

func TestWorkerLostLease(t *testing.T) {
	q := open(t, "")
	now := time.Unix(100, 0)
	q.now = func() time.Time { return now }
	must(t, q.Enqueue(task("a").Request))
	started := make(chan Job, 1)
	canceled := make(chan struct{})
	beat := make(chan time.Time)
	w, e := q.startWorker(context.Background(), workerConfig(), func(ctx context.Context, j Job) error {
		started <- j
		<-ctx.Done()
		close(canceled)
		return nil
	}, func(time.Duration) (<-chan time.Time, func()) { return beat, func() {} })
	must(t, e)
	old := await(t, started)
	now = old.LeaseUntil
	next := take(t, q)
	select {
	case beat <- now:
	case <-time.After(5 * time.Second):
		t.Fatal("no heartbeat")
	}
	await(t, canceled)
	if w.Wait() != ErrStale || onlyJob(t, q) != next {
		t.Fatal("stale owner changed new lease")
	}
}

func TestWorkerDrainFailure(t *testing.T) {
	q := open(t, "")
	now := time.Unix(100, 0)
	q.now = func() time.Time { return now }
	must(t, q.Enqueue(task("a").Request))
	started, release := make(chan struct{}), make(chan struct{})
	w, e := q.StartWorker(context.Background(), workerConfig(), func(context.Context, Job) error {
		close(started)
		<-release
		return errors.New("busy")
	})
	must(t, e)
	await(t, started)
	result := drainWorker(t, w)
	close(release)
	must(t, await(t, result))
	if j := onlyJob(t, q); j.State != Pending || j.LastError != "busy" || j.Attempt != 1 || !j.ReadyAt.Equal(now.Add(time.Minute)) {
		t.Fatal(j)
	}
}

func TestWorkerConfig(t *testing.T) {
	q := open(t, "")
	for _, opt := range []WorkerOptions{{}, {Name: "x", TTL: 1}, {Name: "x", TTL: ttl}, {Name: "x", TTL: ttl, PollInterval: ttl, RetryDelay: -1}} {
		if _, err := q.StartWorker(context.Background(), opt, func(context.Context, Job) error { return nil }); err == nil {
			t.Fatal(opt)
		}
	}
	if _, err := q.StartWorker(context.Background(), workerConfig(), nil); err == nil {
		t.Fatal("nil handler")
	}
}

func TestWorkerGroupDrain(t *testing.T) {
	q := open(t, "")
	const n = 4
	for _, id := range []string{"a", "b", "c", "d", "waiting"} {
		must(t, q.Enqueue(task(id).Request))
	}
	started := make(chan Job, n+1)
	release := make(chan struct{})
	var workers [n]*Worker
	for i := range workers {
		opt := workerConfig()
		opt.Name = string(rune('A' + i))
		w, err := q.StartWorker(context.Background(), opt, func(_ context.Context, j Job) error {
			started <- j
			<-release
			return nil
		})
		must(t, err)
		workers[i] = w
	}
	seen := map[string]bool{}
	for range workers {
		seen[await(t, started).ID] = true
	}
	if len(seen) != n {
		t.Fatal(seen)
	}
	var drains [n]<-chan error
	for i, w := range workers {
		drains[i] = drainWorker(t, w)
	}
	close(release)
	for _, d := range drains {
		must(t, await(t, d))
	}
	phases(t, q, "completed", "completed", "completed", "completed", "ready")
}

// Synchronize with Finish after it receives the handler's error but before
// it acquires the queue mutex. Cancellation must prevent a late retry write.
type pausedFailure struct{ entered, resume chan struct{} }

func (e pausedFailure) Error() string { close(e.entered); <-e.resume; return "busy" }

func TestWorkerAbortBeforeFinishCommit(t *testing.T) {
	q := open(t, "")
	must(t, q.Enqueue(task("job").Request))
	gate := pausedFailure{make(chan struct{}), make(chan struct{})}
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, e := q.StartWorker(parent, workerConfig(), func(context.Context, Job) error { return gate })
	must(t, e)
	await(t, gate.entered)
	cancel()
	close(gate.resume)
	await(t, w.done)
	if err := w.Wait(); err != context.Canceled {
		t.Fatal(err)
	}
	if j := onlyJob(t, q); j.State != Running || j.LastError != "" {
		t.Fatal(j)
	}
}
