#!/usr/bin/env bash
# check-test-waits.sh fails when a test calls time.Sleep. A test never waits
# a fixed time and hopes something has happened by then: it waits with
# Gomega's Eventually, or drives a clock it owns (docs/flakes.md).
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
if found=$(git grep -n 'time\.Sleep(' -- '*_test.go'); then
  echo "these tests call time.Sleep; wait with Eventually, or drive a clock the test owns:"
  echo "$found"
  exit 1
fi
