package queue

import (
	"context"
	"errors"
	"time"
)

var ErrLease = errors.New("expected a nonempty UTF-8 worker and positive lease duration")

func (j *Job) clearLease() {
	j.Worker = ""
	j.LeaseUntil = time.Time{}
}

func (j Job) active(c Job, now time.Time) bool {
	return j.ID == c.ID && j.State == Running && j.Attempt == c.Attempt &&
		j.Token == c.Token && j.Worker == c.Worker && now.Before(j.LeaseUntil)
}

// Heartbeat extends an active lease to at least now+ttl. The original
// claim remains usable. A late heartbeat cannot resurrect an expired job.
func (q *Queue) Heartbeat(c Job, ttl time.Duration) (time.Time, error) {
	return q.heartbeat(context.Background(), c, ttl)
}

func (q *Queue) heartbeat(ctx context.Context, c Job, ttl time.Duration) (time.Time, error) {
	if ttl <= 0 {
		return time.Time{}, ErrLease
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := context.Cause(ctx); err != nil {
		return time.Time{}, err
	}
	now := q.now()
	for i, j := range q.jobs {
		if !j.active(c, now) {
			continue
		}
		if until := now.Add(ttl); until.After(j.LeaseUntil) {
			j.LeaseUntil = until
			if err := q.commit(i, j); err != nil {
				return time.Time{}, err
			}
		}
		return j.LeaseUntil, nil
	}
	return time.Time{}, ErrStale
}

// RecoverExpired sweeps idle queues without taking a new claim.
func (q *Queue) RecoverExpired() (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.recoverExpired(q.now())
}

// Called with mu held. Publish the whole sweep only after saving it.
func (q *Queue) recoverExpired(now time.Time) (int, error) {
	var next []Job
	count := 0
	for i, j := range q.jobs {
		if j.State != Running || now.Before(j.LeaseUntil) {
			continue
		}
		if next == nil {
			next = append([]Job(nil), q.jobs...)
		}
		next[i] = failed(j, "lease expired", j.LeaseUntil)
		count++
	}
	if count > 0 {
		if err := q.save(next); err != nil {
			return 0, err
		}
		q.jobs = next
	}
	return count, nil
}
