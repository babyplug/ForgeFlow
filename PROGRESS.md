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
