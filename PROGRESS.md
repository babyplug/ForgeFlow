# ForgeFlow · 24 Dec 2026 · Worker leases

Parent [PR #1](https://github.com/babyplug/ForgeFlow/pull/1) at 6587d0c4a2d60ae0806c3de04dc75acebd12d5a3 had 11 tests and 97.2% queue coverage. This branch is feat/worker-lease, based on feat/queue-core.

Added named claims, heartbeat renewal, per-job attempt fencing, automatic expiry on claim, explicit sweeps, and restart recovery compatible with old snapshots. The default Claim now expires after 30 seconds. See README.md for the delivery contract and run commands.

Local Go 1.24.4 linux/amd64 passed 16 tests, go test -race -cover -count=10 ./queue (98.1%), go vet ./... and the retry demo. Five new tests cover deadline equality, stale owners and tokens, persisted renewal and restart, failed writes, exhausted retries, invalid leases and concurrent takeover.

Next work

- Exercise a handler loop with heartbeat cancellation, multiple workers and a recovery demo. The current demo covers ordinary retries only.
- Keep one process per snapshot. No background timer or distributed lock is provided. Queue fencing alone cannot protect downstream writes.
- Keep DAG validation separate from execution.

## Publication · 24 Dec 2026

Created feat/worker-lease from the PR #1 head above for stacked review against feat/queue-core. Compared the archive to the tested workspace byte for byte. All implementation, test, module and README files matched. Only this progress log changed. The test results above were reproduced before archiving. The publication environment lacked a Go toolchain, so no additional run was performed here.

## Multi-worker failure tests and recovery demo · 24 Dec 2026

Based on [PR #2](https://github.com/babyplug/ForgeFlow/pull/2) at 6425139f95e5c9a297573461b88041ff489a29bb. Queue implementation unchanged.

- Eight concurrent named workers claim separate jobs. Four renew while four expire. Competing replacements take only abandoned jobs. Late failures cannot schedule retries over a newer claim.
- Forced rename failure rolls back a mixed batch. A successful sweep persists pending, dead and still-running jobs together. Restart rejects a corrupt lease without rewriting an earlier valid claim.
- The recovery demo and integration test use a child process that exits after renewal. Only after exit does the new owner recover, reject the old token and persist completion.

Go 1.24.4 linux/amd64 passed 20 top-level tests (19 queue and one recovery), go test ./..., go test -race -count=10 -cover ./..., go vet ./..., and both demos. Statement coverage was 98.1% for queue and 64.6% for cmd/recovery. The original cmd/demo has no automated tests. Both TestMixed cases passed 50 additional shuffled race runs.

Run go run ./cmd/recovery from the module root. See README.md for commands and expected output. One process owns each snapshot at a time. No shared-file multi-process safety, power-loss guarantee or distributed durability was tested. The demo simulates abrupt exit with os.Exit. Handler cancellation remains outside this test milestone.

## Workflow dependencies and terminal dashboard · 24 Dec 2026

Parent [PR #3](https://github.com/babyplug/ForgeFlow/pull/3) at 86ba15800fecc092ef6da8d999a11f86dafdc574.

Submit validates missing references, duplicate edges and cycles before publishing jobs and dependencies together. Claims require every parent to be done. Dashboard derives waits and transitive failures from the same locked state. Existing lease, fencing and retry operations remain in use.

Run go run ./cmd/workflow for five completions or go run ./cmd/workflow -fail for two completions, one exhausted job and two blocked descendants. See README.md for the API and snapshot migration.

Go 1.24.4 linux/amd64 passed go test ./... and 30 top-level tests in a fresh run, up from 20. go test -race -cover -count=10 ./... passed with 97.3% queue, 69.7% cmd/workflow and 64.6% cmd/recovery statement coverage. cmd/demo has no automated tests. go test -race -count=50 -shuffle=on -run TestConcurrentJoin ./queue and go vet ./... passed. Both workflow modes, the retry demo and the subprocess recovery demo passed.

Tests include reverse declaration order, concurrent submission and join, failure propagation, write rollback, corrupt graph rejection, restart during backoff and lease expiry with fencing. The terminal demo prints snapshots of an in-memory run. File-backed workflows require exclusive process ownership and the new reader. No shared-file concurrency or distributed durability claim.

## F01 · Concurrent enqueue and idempotency · 24 Dec 2026

Parent [PR #4](https://github.com/babyplug/ForgeFlow/pull/4) at a6d9f435f00f9b59c485e3e2417be1aa14c6bd2f. Added queue/enqueue_test.go and contract documentation. No production code or API changes.

Thirty-two producers wait at a common gate without sleeps. All identical requests succeed. With two payloads or two retry budgets, 16 calls matching the persisted winner succeed and the other 16 return ErrConflict. The test reopens the snapshot, checks replay and conflict behavior, requires one job and one initial claim, then verifies persisted completion. A separate fake-clock test covers concurrent replays after heartbeat and during backoff, restart, retry and stale claim fencing.

Go 1.24.4 linux/amd64 passed go test ./... and 32 top-level tests in a fresh run. go test -race -cover -count=10 ./... passed with statement coverage of 97.3% queue, 69.7% cmd/workflow and 64.6% cmd/recovery. cmd/demo has no tests. go test -race -shuffle=on -count=100 -run '^TestConcurrentEnqueue' ./queue and go vet ./... passed.

One Queue owns the file at a time. Reopen checks committed state, not power-loss durability or concurrent process access.

## F02 · Snapshot backward compatibility · 24 Dec 2026

Parent [PR #5](https://github.com/babyplug/ForgeFlow/pull/5) at a62ddaa4ba3b3da9e5d85d7c55a4ea2f04cd3d61. queue/compat_test.go embeds the actual JSON output of three historical writers run with a fixed UTC clock at Unix second 1000. Temporary files were compared byte for byte with the embedded fixtures. Tests write only under t.TempDir().

| Writer | Shape | Behavior on read |
| --- | --- | --- |
| PR #1, 6587d0c | Job array without lease fields | Absent worker, token and deadline default to empty, zero and zero time. Pending and terminal jobs retain their state. Interrupted work returns to pending or dead according to the original attempt budget. The next claim uses the incremented attempt as its token. |
| PR #2, 6425139 and unchanged PR #3 writer | Job array with lease metadata | Restart clears interrupted ownership and retains the attempt and token. Reclaim advances the token even for the same worker. |
| PR #4, a6d9f43 and unchanged PR #5 writer | Object containing Jobs and Workflows | Restore dependencies and completed parents. Block children until recovered parents succeed. |

A second open without further work leaves recovered bytes unchanged. The first successful workflow submission upgrades the array to the object format while preserving unrelated jobs. There is no version field. Older readers need not understand newer snapshots. Do not downgrade a workflow file or use a pre-lease writer on lease data.

Before the fix, TestSnapshotCompatRejectWithoutRewrite reproduced four destructive reads on PR #5. The JSON decoder ignored a future Version, an unknown lease field and an unknown dependency rule, and replaced malformed UTF-8. Recovery then rewrote the file. Both supported shapes now reject unknown struct fields and invalid UTF-8 before recovery. Truncated and trailing documents remain rejected. The tests check unchanged input bytes in all six cases. This is not a checksum or a general corruption detector. The writer, schema, API and atomic rename path are unchanged. One process must exclusively own the snapshot.

Go 1.24.4 linux/amd64 passed go test ./... and 36 top-level tests in a fresh run. go test -race -cover -count=10 ./... passed with statement coverage of 97.4% queue, 69.7% cmd/workflow and 64.6% cmd/recovery. cmd/demo has no tests. go vet ./... passed. Reproduce the four focused cases and stress run with

    go test -v -count=1 -run '^TestSnapshotCompat' ./queue
    go test -race -shuffle=on -count=100 -run '^TestSnapshotCompat' ./queue

## F03 · Graceful worker shutdown · 24 Dec 2026

Parent [PR #6](https://github.com/babyplug/ForgeFlow/pull/6) at 8dcfdc12d4261165195c2027e7301f401f5a2236.

StartWorker separates intake cancellation from handler cancellation. Shutdown drains with heartbeats until the caller's deadline. Parent cancellation or drain timeout stops renewal and leaves an unacknowledged claim for expiry or restart. The worker alone records handler results. Existing public queue methods and snapshot formats are unchanged. See README.md for the API and go run ./cmd/shutdown for both paths.

Go 1.24.4 linux/amd64 passed go test ./... and 47 top-level tests in a fresh run. go test -race -cover -count=10 ./... passed with 96.2% queue, 77.8% cmd/shutdown, 69.7% cmd/workflow and 64.6% cmd/recovery statement coverage. cmd/demo has no tests. All ten focused tests passed go test -race -count=100 -shuffle=on -run '^TestWorker' ./queue. go vet ./... passed. The shutdown demo drained the first job without taking the next, then demonstrated timeout, token 2 after restart, stale acknowledgement rejection and two completed jobs.

Tests use channel barriers, controlled ticks and queue time to cover idle stop, claim races, draining four workers, workflow gating, retries, late success, lease loss, restart and abort during heartbeat or Finish. The runnable demo uses a real timeout. A timed-out caller must account for already-admitted I/O and handlers that ignore cancellation. Wait joins only the consumer loop. External effects can repeat. Retain one process per snapshot.

## F04 · Workflow blocked reasons · 24 Dec 2026

Parent [PR #7](https://github.com/babyplug/ForgeFlow/pull/7) at d3b3afa9af73fe95585201ecf829cc9053900cfc.

The existing dashboard already supplied BlockedBy and FailedAncestor. Only the terminal renderer and its tests changed. UNFINISHED lists sorted direct prerequisite IDs. The status reads "blocked (waiting)" while work can still succeed, including during retry. It reads "blocked (upstream failure)" after a terminal failure. FAILURE SOURCE may name an indirect ancestor. The display omits payloads and handler error text. Queue phases, scheduling, retry budgets and persistence are unchanged.

TestDiamondDashboard compares the rendered D row with actual claims for A → B,C → D. It checks reverse input order, B completed while C runs, C retry and exhaustion, successful release of D, and hidden payloads. TestRenderTransitiveFailure checks indirect failure and stable sorting without mutating the input. The CLI shows point-in-time snapshots and one failure source per row.

Go 1.24.4 linux/amd64 passed go test ./... and 49 top-level tests in a fresh run. go test -race -cover -count=10 ./... passed with statement coverage of 76.2% cmd/workflow, 96.2% queue, 77.8% cmd/shutdown and 64.6% cmd/recovery. cmd/demo has no tests. go test -race -shuffle=on -count=100 ./cmd/workflow and go vet ./... passed. Both go run ./cmd/workflow and go run ./cmd/workflow -fail passed. The latter showed notify waiting on publish, then blocked by the terminal checks failure.

## F05 · Opt-in capped exponential backoff with full jitter · 25 Dec 2026

Parent [PR #8](https://github.com/babyplug/ForgeFlow/pull/8) at b3a4c9dc6778039c25c4c5e566cc54f41992910d.

Added FullJitter.Delay and StartWorkerWithBackoff. No external dependency, snapshot change or change to Finish, WorkerOptions, fixed-delay defaults, scheduler, lease recovery or fencing. README.md documents the one-based window, inclusive range, injected generator and worker configuration.

Tests exercise both endpoints, midpoint, maximum duration and attempt, invalid policies and samples, zero delay, persisted deadlines across two reopens per retry, exact eligibility, exhaustion without an extra draw, recovery and reassignment during a draw. Only ReadyAt persists. The policy is local to each worker. The generator must return promptly. Single-process snapshot ownership still applies.

Go 1.24.4 linux/amd64 passed go test ./... and a fresh run of 55 top-level tests plus one executable example. go test -race -cover -count=10 ./... passed with 96.3% queue, 77.8% cmd/shutdown, 76.2% cmd/workflow and 64.6% cmd/recovery statement coverage. cmd/demo has no tests. go test -race -count=100 -shuffle=on -run 'FullJitter|Backoff|TestWorkerDrainFailure|TestScheduling' ./queue and go vet ./... passed. The deterministic example, go run ./cmd/demo and go run ./cmd/shutdown passed.
