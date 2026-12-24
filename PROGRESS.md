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
