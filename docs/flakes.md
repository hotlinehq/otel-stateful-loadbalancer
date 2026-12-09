# Flaky tests

A test that passes and fails on the same code is a bug: log it here and fix it, never just run it again.

Rules that keep tests steady:
- No `time.Sleep` (`.github/scripts/check-test-waits.sh` fails on it). Wait with Gomega's `Eventually`, or drive a clock the test owns.
- A test that needs a port takes one the system picked and keeps it open, never a port picked and let go.
- Every branch that depends on timing has a test that forces each way.

## Log

None yet.
