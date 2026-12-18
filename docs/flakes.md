# Flaky tests

A test that passes and fails on the same code is a bug: log it here and fix it, never just run it again.

Rules that keep tests steady:
- No `time.Sleep` (`.github/scripts/check-test-waits.sh` fails on it). Wait with Gomega's `Eventually`, or drive a clock the test owns.
- A test that needs a port takes one the system picked and keeps it open, never a port picked and let go.
- Every branch that depends on timing has a test that forces each way.

## Log

- **2026-12-10, `keeps a restarted pod's keys, and reaches it at its new IP`** (exporter, Kubernetes, over http). Failed once in CI: 10 of 26 spans delivered after 1 second. A restarted receiver starts closed, and the proposer opens it at its next round, up to 2 seconds later, so the default 1-second wait was too short. Fixed: every wait for delivery in `kubernetes_test.go` waits as long as a ring change (`ringChange`).
- **2026-12-13, `make cover` on the Kubernetes store** (pull request 49). Coverage failed once in CI: `Swap`'s return on a conflict and the fake API server's refusal of an update made from an old copy were not run. Only the racing-proposers test reached them, when a racer happened to lose at the update rather than at the version check. Fixed: `refuses the write as a conflict` in `store/kube` rewrites the ConfigMap just before the process's update, so the conflict comes every time.
- **2026-12-18, `reads a write of its own process at once`** (S3 store, on the fake clock, with the fake S3 in memory). Failed 7 of 150 focused runs. The watch takes its wake-up channel for a write of its own process only when it reaches its `select`, so a write made before that, or during its read, wakes nobody, and the watch waits for its next read, an hour away in this test. On the real clock the network round trip hid it. The folder store's watch had the same shape. Fixed: both watches take the channel before each read (store decision 33); 0 failures in 200 focused runs.
