#!/usr/bin/env bash
# check-goroutines.sh fails when code starts a goroutine with no panic
# catcher. Nothing catches a panic in a goroutine of the Collector's
# exporter or of a receiver's guard, so one panic there stops the whole
# process, and every key it owns with it (the same rule as Hotline's,
# docs/decisions/scaffold.md). A goroutine either runs its work through a
# panic catcher, or the comment right above its go statement says why it
# needs none:
#
#   // uncaught: it copies bytes and reads nothing of them.
#   go func() { ... }()
#
# Tests are left out. Go's own parser finds the go statements
# (check-goroutines/main.go).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(git rev-parse --show-toplevel)
# The checker uses only Go's standard library and is no module's, so it
# runs outside the repository's workspace.
if ! found=$(cd "$here/check-goroutines" && GOWORK=off go run main.go "$root"); then
  echo "these goroutines have no panic catcher: run their work through one, or put a // uncaught: <reason> comment right above:"
  echo "$found"
  exit 1
fi
