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
