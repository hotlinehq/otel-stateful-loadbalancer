# Flaky tests

A test that passes and fails on the same code is a bug: log it here and fix it, never just run it again.

Rules that keep tests steady:
- No `time.Sleep` (`.github/scripts/check-test-waits.sh` fails on it). Wait with Gomega's `Eventually`, or drive a clock the test owns.
- A test that needs a port takes one the system picked and keeps it open, never a port picked and let go.
- Every branch that depends on timing has a test that forces each way.

## Log

- **2026-12-10, `keeps a restarted pod's keys, and reaches it at its new IP`** (exporter, Kubernetes, over http). Failed once in CI: 10 of 26 spans delivered after 1 second. A restarted receiver starts closed, and the proposer opens it at its next round, up to 2 seconds later, so the default 1-second wait was too short. Fixed: every wait for delivery in `kubernetes_test.go` waits as long as a ring change (`ringChange`).
