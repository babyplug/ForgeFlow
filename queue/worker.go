package queue

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"
)

// WorkerOptions configures one sequential consumer. Start several on the same
// Queue for parallelism. PollInterval controls idle polling only.
type WorkerOptions struct {
	Name                          string
	TTL, PollInterval, RetryDelay time.Duration
}

type workerSettings struct {
	WorkerOptions
	backoff *FullJitter
}

// Worker owns all heartbeats and acknowledgements for its handler.
type Worker struct {
	stopping <-chan struct{}
	stop     context.CancelFunc
	abort    context.CancelCauseFunc
	done     chan struct{}
	err      error // published by closing done
}

type tickSource func(time.Duration) (<-chan time.Time, func())

func ticks(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(d)
	return t.C, t.Stop
}

// StartWorker starts one consumer. Cancel parent to abort immediately.
// Use Shutdown with a separate deadline to drain instead. Handlers must
// respect cancellation and must not finish or renew claims themselves.
func (q *Queue) StartWorker(parent context.Context, opt WorkerOptions, handle func(context.Context, Job) error) (*Worker, error) {
	return q.startWorker(parent, opt, handle, ticks)
}

func (q *Queue) startWorker(parent context.Context, opt WorkerOptions, handle func(context.Context, Job) error, tick tickSource) (*Worker, error) {
	return q.launch(parent, workerSettings{WorkerOptions: opt}, handle, tick)
}

func (q *Queue) launch(parent context.Context, opt workerSettings, handle func(context.Context, Job) error, tick tickSource) (*Worker, error) {
	if opt.Name == "" || !utf8.ValidString(opt.Name) || opt.TTL < 3*time.Nanosecond {
		return nil, ErrLease
	}
	if opt.PollInterval <= 0 || opt.RetryDelay < 0 || handle == nil {
		return nil, errors.New("expected positive poll interval, nonnegative retry delay and handler")
	}
	active, abort := context.WithCancelCause(parent)
	intake, stop := context.WithCancel(active)
	w := &Worker{stopping: intake.Done(), stop: stop, abort: abort, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		defer abort(nil)
		defer stop()
		w.err = q.consume(intake, active, opt, handle, tick)
	}()
	return w, nil
}

// Stopping closes when intake stops, before any outstanding drain finishes.
func (w *Worker) Stopping() <-chan struct{} { return w.stopping }

// Wait waits for the consumer loop. An uncooperative handler can outlive it.
func (w *Worker) Wait() error { <-w.done; return w.err }

// Shutdown closes intake and drains the current claim, renewing it until
// completion or ctx cancellation. A timeout aborts the worker for all callers.
// Wait joins the loop after any already-started queue write returns.
func (w *Worker) Shutdown(ctx context.Context) error {
	w.stop()
	select {
	case <-w.done:
		return w.err
	default:
	}
	select {
	case <-w.done:
		return w.err
	case <-ctx.Done():
		w.abort(context.Cause(ctx))
		return context.Cause(ctx)
	}
}

func (q *Queue) consume(intake, active context.Context, opt workerSettings, handle func(context.Context, Job) error, tick tickSource) error {
	for intake.Err() == nil {
		job, err := q.claimFor(intake, opt.Name, opt.TTL)
		if err == ErrEmpty {
			poll, stop := tick(opt.PollInterval)
			select {
			case <-intake.Done():
			case <-poll:
			}
			stop()
			continue
		}
		if err != nil {
			if intake.Err() != nil && err == context.Canceled {
				return context.Cause(active)
			}
			return err
		}
		// A claim admitted before stop belongs to the drain even if its write
		// completed after intake closed.
		if err = q.execute(active, opt, job, handle, tick); err != nil {
			return err
		}
	}
	return context.Cause(active)
}

func (q *Queue) execute(active context.Context, opt workerSettings, job Job, handle func(context.Context, Job) error, tick tickSource) error {
	if err := context.Cause(active); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(active)
	defer cancel()
	beat, stop := tick(opt.TTL / 3)
	defer stop()
	// A late result can be discarded without blocking the handler or giving
	// it a path back into the queue.
	result := make(chan error, 1)
	go func() { result <- handle(ctx, job) }()
	for {
		select {
		case <-active.Done():
			return context.Cause(active)
		case <-beat:
			if _, err := q.heartbeat(active, job, opt.TTL); err != nil {
				return err
			}
		case cause := <-result:
			delay := opt.RetryDelay
			if opt.backoff != nil && cause != nil && job.Attempt < job.MaxAttempts {
				if err := context.Cause(active); err != nil {
					return err
				}
				// Draw outside the queue lock. finish rechecks cancellation and fencing.
				var err error
				delay, err = opt.backoff.Delay(job.Attempt)
				if err != nil {
					return err
				}
			}
			return q.finish(active, job, cause, delay)
		}
	}
}
