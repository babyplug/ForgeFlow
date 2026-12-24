// Command recovery demonstrates a process exit between heartbeat and Finish.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/babyplug/ForgeFlow/queue"
)

const crashCode = 42
const snapshot = "jobs.json"

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--child" {
		crash()
	}
	if err := run(os.Stdout); err != nil {
		log.Fatal(err)
	}
}

// The parent supplies a fresh working directory. Never reuse a user's file.
func crash() {
	f, err := os.OpenFile(snapshot, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		log.Fatal(err)
	}
	if _, err = f.WriteString("[]"); err != nil {
		log.Fatal(err)
	}
	if err = f.Close(); err != nil {
		log.Fatal(err)
	}
	q, err := queue.Open(snapshot)
	if err != nil {
		log.Fatal(err)
	}
	if err = q.Enqueue(queue.Request{ID: "invoice-42", MaxAttempts: 2}); err != nil {
		log.Fatal(err)
	}
	job, err := q.ClaimFor("alpha", time.Minute)
	if err != nil {
		log.Fatal(err)
	}
	if _, err = q.Heartbeat(job, 2*time.Minute); err != nil {
		log.Fatal(err)
	}
	if err = json.NewEncoder(os.Stdout).Encode(job); err != nil {
		log.Fatal(err)
	}
	os.Exit(crashCode)
}

func run(out io.Writer) error {
	dir, err := os.MkdirTemp("", "forgeflow-recovery-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(exe, "--child")
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	data, err := cmd.Output() // Wait for the sole file owner to exit.
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crashCode {
		return fmt.Errorf("expected child exit 42, got %v", err)
	}
	var old queue.Job
	if err = json.Unmarshal(data, &old); err != nil {
		return err
	}
	fmt.Fprintf(out, "%s token=%d heartbeat committed, exited before Finish\n", old.Worker, old.Token)
	path := filepath.Join(dir, snapshot)
	q, err := queue.Open(path)
	if err != nil {
		return err
	}
	next, err := q.ClaimFor("beta", time.Minute)
	if err != nil {
		return err
	}
	if next.ID != old.ID || next.Token <= old.Token || next.LastError != "interrupted" {
		return fmt.Errorf("unexpected recovery %+v", next)
	}
	fmt.Fprintf(out, "%s token=%d recovered %s (%s)\n", next.Worker, next.Token, next.ID, next.LastError)
	if err = q.Finish(old, nil, 0); err != queue.ErrStale {
		return fmt.Errorf("expected stale acknowledgement, got %v", err)
	}
	fmt.Fprintln(out, "alpha replay rejected (ErrStale)")
	if err = q.Finish(next, nil, 0); err != nil {
		return err
	}
	q, err = queue.Open(path)
	if err != nil {
		return err
	}
	jobs := q.Jobs()
	if len(jobs) != 1 || jobs[0].State != queue.Done || jobs[0].Token != next.Token {
		return fmt.Errorf("unexpected snapshot %+v", jobs)
	}
	fmt.Fprintf(out, "%s %s after reopen\n", next.ID, jobs[0].State)
	return nil
}
