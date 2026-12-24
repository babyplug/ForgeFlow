package queue

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// FullJitter samples an integer nanosecond delay from zero through the
// capped exponential window, inclusive. Base and Cap must be positive,
// with Base <= Cap. A nil Uint64N uses the standard library generator.
// An injected function must return a uniform value in [0,n), return
// promptly and be concurrency-safe if shared between workers.
type FullJitter struct {
	Base, Cap time.Duration
	Uint64N   func(n uint64) uint64
}

func (p FullJitter) validate() error {
	if p.Base <= 0 || p.Cap < p.Base {
		return errors.New("backoff requires 0 < Base <= Cap")
	}
	return nil
}

// Delay takes the one-based number of the attempt that just failed.
func (p FullJitter) Delay(attempt int) (time.Duration, error) {
	if err := p.validate(); err != nil {
		return 0, err
	}
	if attempt < 1 {
		return 0, errors.New("backoff attempt must be positive")
	}
	// Check against the shifted cap before multiplying, even for MaxInt.
	window := p.Cap
	shift := attempt - 1
	if shift < 63 && p.Base <= p.Cap>>shift {
		window = p.Base << shift
	}
	// The inclusive upper endpoint may be MaxInt64.
	n := uint64(window) + 1
	draw := p.Uint64N
	if draw == nil {
		draw = rand.Uint64N
	}
	sample := draw(n)
	if sample >= n {
		return 0, errors.New("backoff random sample outside requested range")
	}
	return time.Duration(sample), nil
}

// StartWorkerWithBackoff applies jitter only to retryable handler errors.
// Set opt.RetryDelay to zero. Lease expiry and restart keep their existing
// recovery rules. An invalid sample stops the worker without acknowledging.
func (q *Queue) StartWorkerWithBackoff(parent context.Context, opt WorkerOptions, policy FullJitter, handle func(context.Context, Job) error) (*Worker, error) {
	if err := policy.validate(); err != nil {
		return nil, err
	}
	if opt.RetryDelay != 0 {
		return nil, errors.New("cannot combine RetryDelay with backoff")
	}
	return q.launch(parent, workerSettings{WorkerOptions: opt, backoff: &policy}, handle, ticks)
}
