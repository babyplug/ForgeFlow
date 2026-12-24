// Package queue implements a single-process, optionally file-backed job queue.
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unicode/utf8"
)

var (
	ErrEmpty    = errors.New("no job ready")
	ErrStale    = errors.New("claim is no longer active")
	ErrConflict = errors.New("job ID already used for a different request")
)

type State string

const (
	Pending State = "pending"
	Running State = "running"
	Done    State = "done"
	Dead    State = "dead"
)

// Request is immutable. Reusing an ID with identical input is idempotent.
type Request struct {
	ID, Payload string
	MaxAttempts int
}

type Job struct {
	Request
	State      State
	Attempt    int
	ReadyAt    time.Time
	LastError  string
	Worker     string
	Token      int // Per-job fencing token, equal to the last attempt number.
	LeaseUntil time.Time
}

type Queue struct {
	mu    sync.Mutex
	path  string
	jobs  []Job
	now   func() time.Time
	graph workflowGraph
}

func (r Request) valid() bool {
	return r.ID != "" && r.MaxAttempts > 0 && utf8.ValidString(r.ID) && utf8.ValidString(r.Payload)
}

func (j Job) valid() bool {
	if !j.Request.valid() || j.Attempt < 0 || j.Attempt > j.MaxAttempts {
		return false
	}
	// Legacy snapshots have no lease metadata.
	if j.Token != 0 && j.Token != j.Attempt {
		return false
	}
	if j.Worker != "" || !j.LeaseUntil.IsZero() || (j.State == Running && j.Token != 0) {
		if j.State != Running || j.Worker == "" || j.LeaseUntil.IsZero() || j.Token == 0 {
			return false
		}
	}
	switch j.State {
	case Pending:
		return j.Attempt < j.MaxAttempts
	case Running, Done:
		return j.Attempt > 0
	case Dead:
		return j.Attempt == j.MaxAttempts
	default:
		return false
	}
}

// Open requires exclusive ownership of path. An empty path selects memory only.
// Interrupted attempts consume their retry budget just like explicit failures.
func Open(path string) (*Queue, error) {
	q := &Queue{path: path, now: time.Now}
	if path == "" {
		return q, nil
	}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return q, nil
	}
	if err != nil {
		return nil, err
	}
	if err = q.decode(b); err != nil {
		return nil, err
	}
	if q.jobs == nil {
		return nil, errors.New("invalid queue snapshot")
	}
	seen := map[string]bool{}
	dirty := false
	for i, j := range q.jobs {
		if seen[j.ID] || !j.valid() {
			return nil, fmt.Errorf("invalid snapshot at job %d", i)
		}
		seen[j.ID] = true
		if j.State == Running {
			q.jobs[i] = failed(j, "interrupted", q.now())
			dirty = true
		}
	}
	if err = q.restoreGraph(); err != nil {
		return nil, err
	}
	if dirty {
		if err = q.save(q.jobs); err != nil {
			return nil, err
		}
	}
	return q, nil
}

// save writes beside the destination so rename is atomic on POSIX filesystems.
func (q *Queue) save(jobs []Job) error {
	return q.saveWith(jobs, q.graph.flows)
}

func (q *Queue) saveWith(jobs []Job, flows map[string][]Node) error {
	if q.path == "" {
		return nil
	}
	f, err := os.CreateTemp(filepath.Dir(q.path), ".forgeflow-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	var data any = jobs
	if len(flows) > 0 {
		data = snapshot{jobs, flows}
	}
	err = json.NewEncoder(f).Encode(data)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), q.path)
}

// commit runs under mu. A failed write must not expose an uncommitted job.
func (q *Queue) commit(i int, j Job) error {
	next := q.jobs
	if q.path != "" {
		next = append([]Job(nil), next...)
	}
	if i == len(next) {
		next = append(next, j)
	} else {
		next[i] = j
	}
	if err := q.save(next); err != nil {
		return err
	}
	q.jobs = next
	return nil
}

func (q *Queue) Enqueue(r Request) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !r.valid() {
		return errors.New("expected nonempty ID, UTF-8 text and positive MaxAttempts")
	}
	for _, j := range q.jobs {
		if j.ID == r.ID {
			if j.Request != r || q.graph.owner[r.ID] != "" {
				return ErrConflict
			}
			return nil
		}
	}
	return q.commit(len(q.jobs), Job{Request: r, State: Pending, ReadyAt: q.now()})
}

// Claim picks the earliest ready job. Insertion order breaks ties.
func (q *Queue) Claim() (Job, error) {
	return q.ClaimFor("default", 30*time.Second)
}

// ClaimFor recovers expired jobs before selecting a new attempt.
func (q *Queue) ClaimFor(worker string, ttl time.Duration) (Job, error) {
	return q.claimFor(context.Background(), worker, ttl)
}

func (q *Queue) claimFor(ctx context.Context, worker string, ttl time.Duration) (Job, error) {
	if worker == "" || !utf8.ValidString(worker) || ttl <= 0 {
		return Job{}, ErrLease
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := context.Cause(ctx); err != nil {
		return Job{}, err
	}
	now := q.now()
	if _, err := q.recoverExpired(now); err != nil {
		return Job{}, err
	}
	best := -1
	for i, j := range q.jobs {
		if j.State == Pending && !j.ReadyAt.After(now) && q.ready(i) && (best < 0 || j.ReadyAt.Before(q.jobs[best].ReadyAt)) {
			best = i
		}
	}
	if best < 0 {
		return Job{}, ErrEmpty
	}
	if err := context.Cause(ctx); err != nil {
		return Job{}, err
	}
	j := q.jobs[best]
	j.Attempt++
	j.Token = j.Attempt
	j.Worker = worker
	j.LeaseUntil = now.Add(ttl)
	j.State = Running
	if err := q.commit(best, j); err != nil {
		return Job{}, err
	}
	return j, nil
}

func failed(j Job, msg string, at time.Time) Job {
	j.clearLease()
	j.LastError = msg
	j.State = Pending
	j.ReadyAt = at
	if j.Attempt >= j.MaxAttempts {
		j.State = Dead
	}
	return j
}

// Finish acknowledges success with nil, or retries after delay on failure.
// The stored deadline governs validity even after renewal.
func (q *Queue) Finish(claim Job, cause error, delay time.Duration) error {
	return q.finish(context.Background(), claim, cause, delay)
}

func (q *Queue) finish(ctx context.Context, claim Job, cause error, delay time.Duration) error {
	if delay < 0 {
		return errors.New("negative retry delay")
	}
	var reason string
	if cause != nil {
		reason = cause.Error()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	for i, j := range q.jobs {
		if j.active(claim, q.now()) {
			if cause == nil {
				j.clearLease()
				j.State = Done
				j.LastError = ""
			} else {
				j = failed(j, reason, q.now().Add(delay))
			}
			return q.commit(i, j)
		}
	}
	return ErrStale
}

func (q *Queue) Jobs() []Job {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]Job(nil), q.jobs...)
}
