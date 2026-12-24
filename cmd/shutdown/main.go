// Command shutdown contrasts graceful drain with a timed-out handler.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/babyplug/ForgeFlow/queue"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	dir, err := os.MkdirTemp("", "forgeflow-shutdown-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	for _, mode := range []string{"drain", "timeout"} {
		if err := scenario(filepath.Join(dir, mode), mode); err != nil {
			return err
		}
	}
	return nil
}

func scenario(path, mode string) error {
	q, err := queue.Open(path)
	if err != nil {
		return err
	}
	for _, id := range []string{"first", "second"} {
		if err = q.Enqueue(queue.Request{ID: id, MaxAttempts: 2}); err != nil {
			return err
		}
	}
	parent, abort := context.WithCancel(context.Background())
	defer abort()
	started := make(chan queue.Job, 1)
	release, exited := make(chan struct{}), make(chan struct{})
	w, err := q.StartWorker(parent, queue.WorkerOptions{Name: "alpha", TTL: time.Minute, PollInterval: time.Second},
		func(ctx context.Context, j queue.Job) error {
			defer close(exited)
			started <- j
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	if err != nil {
		return err
	}
	var old queue.Job
	select {
	case old = <-started:
	case <-w.Stopping():
		return w.Wait()
	}
	grace := 5 * time.Second
	if mode == "timeout" {
		grace = 50 * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	if mode == "drain" {
		go func() { <-w.Stopping(); close(release) }()
	}
	err = w.Shutdown(ctx)
	loopErr := w.Wait()
	<-exited
	jobs := q.Jobs()
	if jobs[1].Attempt != 0 {
		return errors.New("worker claimed a second job")
	}
	if mode == "drain" {
		if err != nil || loopErr != nil || jobs[0].State != queue.Done {
			return fmt.Errorf("drain failed %v %v", err, loopErr)
		}
		fmt.Println("drain   first=done     second=pending")
		return nil
	}
	if err != context.DeadlineExceeded || loopErr != err || jobs[0].State != queue.Running {
		return fmt.Errorf("unexpected timeout state %v %v", err, loopErr)
	}
	fmt.Println("timeout first=running  second=pending (handler canceled)")
	// The previous loop and handler have exited. Only now reopen the file.
	q, err = queue.Open(path)
	if err != nil {
		return err
	}
	// The untouched second job may be ready before the interrupted retry.
	for i := 0; i < 2; i++ {
		j, err := q.ClaimFor("beta", time.Minute)
		if err != nil {
			return err
		}
		if j.ID == old.ID {
			if j.Token != 2 || j.LastError != "interrupted" || q.Finish(old, nil, 0) != queue.ErrStale {
				return errors.New("recovery fence failed")
			}
			fmt.Println("restart first=retry    token=2, old acknowledgement rejected")
		}
		if err = q.Finish(j, nil, 0); err != nil {
			return err
		}
	}
	for _, j := range q.Jobs() {
		if j.State != queue.Done {
			return errors.New("incomplete recovery")
		}
	}
	fmt.Println("final   first=done     second=done")
	return nil
}
