# ForgeFlow

A small Go queue for exploring job delivery and recovery. This first milestone runs in one process and uses only the standard library.

## Run with Go 1.22+

From the extracted ForgeFlow directory, run

    go run ./cmd/demo
    go test ./...
    go test -race -cover -count=10 ./queue
    go vet ./...

The demo simulates a transient error on the first attempt and prints

    invoice-42 attempt 1 -> pending
    invoice-42 attempt 2 -> done

## Delivery contract

1. Open a queue with queue.Open("") for memory or queue.Open("jobs.json") for a local snapshot in an existing writable directory. Keep one owner per file.
2. Enqueue a queue.Request with a stable ID, UTF-8 payload and positive MaxAttempts. Identical requests are safe to repeat. Reusing an ID with different input returns ErrConflict.
3. Claim returns the earliest eligible job, with insertion order breaking ties. ErrEmpty means no job is ready now. A delayed job may become ready later.
4. Run the handler outside the queue lock. Call Finish with the returned job, an error or nil, and a nonnegative retry delay. Check storage errors before treating a transition as committed.
5. Inspect Jobs for pending, running, done and dead states. The final failed attempt moves the job to dead. The ID stays reserved even after completion.

A restart treats an interrupted claim as failed. If attempts remain, it becomes eligible immediately. An earlier attempt cannot acknowledge a newer one. A handler may complete its side effect before a crash, so use the job ID as an idempotency key downstream.

## Boundaries

A mutex serializes operations within one Queue. The file backend rewrites the full snapshot with a temporary file, file sync and POSIX rename. It has no cross-process locking, directory sync, pruning or background sweeping. Use it for small local experiments. Store no secrets in payloads or errors. The snapshot is plaintext.

## Worker leases

Claim() now leases to "default" for 30 seconds. Use ClaimFor(worker, ttl)
for explicit ownership. Run the handler outside the lock and call
Heartbeat(claim, ttl) periodically (for example every ttl/3). It returns
the persisted deadline and never shortens the lease. Stop work on lost
ownership. Finish accepts the original claim after renewal.

At the deadline, Heartbeat and Finish return ErrStale even before a sweep.
Claim and ClaimFor sweep automatically. Call RecoverExpired to sweep an
idle queue. Jobs only reports committed state. Expired jobs become pending
at their deadline or dead when out of attempts. Restart immediately fails
all interrupted claims because the previous process must have stopped.

Token increases per job ID on every claim, including after restart. Have
downstream storage atomically reject older tokens for that ID and deduplicate
side effects. Queue fencing cannot interrupt a running handler or undo its
writes. Workers sharing this queue must be trusted goroutines in one process.

Run the focused recovery checks with

    go test -race -v -run 'Test(Heartbeat|Lease|InvalidLease)' ./queue

## Recovery demo and failure tests

Run from the directory containing go.mod with Go 1.22 or newer. The race
detector also requires cgo and a supported C compiler.

    go run ./cmd/recovery
    go test ./...
    go test -race -count=10 -cover ./...
    go test -race -count=50 -shuffle=on -run TestMixed ./queue
    go vet ./...

Expected demo trace

    alpha token=1 heartbeat committed, exited before Finish
    beta token=2 recovered invoice-42 (interrupted)
    alpha replay rejected (ErrStale)
    invoice-42 done after reopen

The demo creates a temporary directory. A child writes the snapshot, sends
its claim to the parent and deliberately exits with code 42. The parent
waits for exit before opening the file. It replays the old acknowledgement
and checks the final state after reopening. The parent exits successfully
only if recovery and fencing work. The temporary directory is removed.

Live contention tests use goroutines sharing one Queue and a fake clock.
The restart test uses sequential process ownership. Neither scenario tests
concurrent file owners, power loss, distributed durability or exactly-once
external effects. An interrupted handler can already have written downstream.

## Workflow terminal dashboard

From the module root, run the successful release and then the failure case.

    go run ./cmd/workflow
    go run ./cmd/workflow -fail

Both use a fresh in-memory queue with a synchronous demo worker. Build
unlocks checks and package. Publish waits for both, then unlocks notify.
With -fail, checks exhausts two attempts. Package completes independently.
Publish and notify remain blocked with checks as their failure source.
The terminal prints snapshots on submission, each claim and at the end.
For live inspection call Dashboard on the worker's own Queue.

### Submit a graph

    err := q.Submit("release-42", []queue.Step{
        {Request: queue.Request{ID: "42/build", MaxAttempts: 2}},
        {Request: queue.Request{ID: "42/test", MaxAttempts: 2},
            DependsOn: []string{"42/build"}},
    })

Check err before running the existing ClaimFor, Heartbeat and Finish loop.
Submit validates the entire graph before one atomic save. IDs are globally
reserved. Workflow names identify immutable runs. Repeating a submission
with identical steps in declaration order is safe even after completion.
Parent order is ignored. Changed definitions and ID reuse return ErrConflict.
Missing or cross-workflow references, duplicate nodes or edges, empty graphs
and cycles return errors matching ErrWorkflow. Forward references are valid.

### Reading status

Dashboard returns detached rows in insertion order. Jobs still exposes
raw queue states. Pending jobs appear as blocked while any parent is
unfinished, delayed until retry time, then ready. A running job appears
expired at its deadline until a claim or RecoverExpired sweeps it.
Done maps to completed and dead to failed. BlockedBy lists direct unfinished
parents. FailedAncestor names one terminal failure, including the failed job
itself. For multiple failures the first affected parent in sorted ID order
wins at each step. A permanent block consumes no attempts. Independent
branches can finish. ErrEmpty alone does not imply workflow success.

The snapshot stays a JSON array until the first workflow is submitted.
Then one JSON object contains Jobs and Workflows together. This version
reads legacy arrays. Earlier binaries cannot read workflow snapshots.
One process must own the file. Never open it from a separate viewer.
Graph validation runs on submission and reopen. Claims scan jobs and
dependencies under the queue mutex. This is intended for small local graphs.
There is no distributed lock, automatic timer or exactly-once side effect.

## Concurrent Enqueue contract

For a standalone job, the first successfully committed request reserves its
ID. Producers sharing one Queue can replay the same ID, payload and
MaxAttempts concurrently. All matching calls succeed. A different valid
payload or retry budget returns ErrConflict. Scheduling determines which
valid request wins. A successful replay does not create another claim,
refresh a lease or shorten retry backoff. Workflow-owned IDs remain reserved
for Submit. These guarantees cover one process per file and do not imply
exactly-once execution of external side effects.

Run the focused stress checks with

    go test -race -shuffle=on -count=100 -run '^TestConcurrentEnqueue' ./queue

## Graceful worker shutdown

Run the two shutdown scenarios and focused tests from the module root.

    go run ./cmd/shutdown
    go test -race -shuffle=on -count=100 -run '^TestWorker' ./queue

The demo first drains one job and leaves the next pending. In the second
run the deadline cancels the handler. Its claim remains running until
recovery. After the loop and handler exit, the demo reopens the snapshot,
rejects the old acknowledgement and completes both jobs.

### Using a worker

    // handle has signature func(context.Context, queue.Job) error.
    worker, err := q.StartWorker(parent, queue.WorkerOptions{
        Name: "alpha", TTL: 30*time.Second,
        PollInterval: 100*time.Millisecond, RetryDelay: time.Second,
    }, handle)
    if err != nil { return err }

    // On a shutdown signal, keep parent alive during the grace period.
    grace, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    return worker.Shutdown(grace)

Each worker processes one job at a time. Share one Queue across workers
and call Shutdown concurrently on all of them to close all intake. The
consumer polls when idle and renews at TTL/3. A handler returns nil on
success or an error for the normal retry/dead path. It must not call Finish
or Heartbeat. Wait reports loop errors such as lease loss or storage failure.
A normally recorded handler failure does not itself stop the loop.

- Shutdown stops intake. Stopping closes at that point. A claim already
  admitted under the queue lock is in flight. Its handler can finish while
  renewals continue. Supply a deadline to bound the wait. A background
  context alone has no time limit.
- Canceling parent aborts immediately. A canceled or expired Shutdown
  context also aborts the worker for all callers. The handler gets a
  cancellation signal. Late results are discarded and the worker stops
  renewing. RecoverExpired or the next claim handles expiry. A restart
  consumes the interrupted attempt according to the existing retry budget.
- Calls waiting on the queue lock check cancellation before mutating state.
  A write already admitted can still commit. Shutdown can return its context
  error before that write finishes. Call Wait before transferring ownership.
  Wait joins the loop and cannot forcibly stop a handler ignoring its context.
  Ensure all users of the old queue have stopped before reopening the file.

The model is at least once within the retry budget. A late handler can
still produce external effects. Deduplicate downstream by job ID and enforce
the fencing token there. Use one process per snapshot. This lifecycle adds
no inter-process coordination or power-loss guarantees.

## Optional full-jitter backoff

StartWorker keeps its fixed RetryDelay, including zero for immediate retry.
Finish still uses its explicit delay. To opt in for one worker, leave
RetryDelay at zero and supply a separate policy.

    policy := queue.FullJitter{Base: 250*time.Millisecond, Cap: 5*time.Second}
    worker, err := q.StartWorkerWithBackoff(parent, queue.WorkerOptions{
        Name: "alpha", TTL: 30*time.Second, PollInterval: 100*time.Millisecond,
    }, policy, handle)

On a retryable handler error at attempt k (starting at 1), the upper bound
is min(Cap, Base × 2^(k−1)). The example's first three windows end at
250 ms, 500 ms and 1 s. Delay(k) selects an integer nanosecond uniformly
from zero through the upper bound, inclusive. Base must be positive and
no greater than Cap. The cap check precedes multiplication. Success and
the last failed attempt skip the draw. A final failure goes directly to dead.

By default the generator is math/rand/v2.Uint64N. For tests supply Uint64N
returning a value in [0,n). It runs outside the lock and must return promptly
and be safe for concurrent use if shared. An out-of-range result stops the
worker, leaving the unacknowledged claim for normal recovery. A late result
cannot bypass cancellation or fencing.

The snapshot stores the committed ReadyAt, not the policy or RNG. Reopening
does not resample the pending delay. Configure each worker again on startup.
The worker handling a later attempt chooses its policy. Eligibility is not
an exact start time because workers poll. Restart and lease expiry retain
their existing interrupted-attempt rules.

Run the deterministic midpoint example and the focused checks with

    go test -v -count=1 -run '^ExampleFullJitter_Delay$' ./queue
    go test -race -count=100 -shuffle=on -run 'FullJitter|Backoff|TestWorkerDrainFailure|TestScheduling' ./queue
