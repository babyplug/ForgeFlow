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

A mutex serializes operations within one Queue. The file backend rewrites the full snapshot with a temporary file, file sync and POSIX rename. It has no cross-process locking, directory sync, pruning or live lease expiry. Use it for small local experiments. Store no secrets in payloads or errors. The snapshot is plaintext.
# ForgeFlow
