#!/usr/bin/env bash
# mutation.sh plants small bugs in one package's code, one at a time, and
# runs the package's tests against each: a bug no test notices "lives", and
# marks a case nobody tests (as in Hotline, docs/decisions/scaffold.md).
#
#   usage: mutation.sh <package>, such as ./ring
#
# It fails when a planted bug lives, or sits on a line no test runs, and
# lists each one in the job summary when it runs on GitHub.
set -euo pipefail
package=$1
cd "$(git rev-parse --show-toplevel)"
# Gremlins times each planted bug against one run of the tests, so a run
# from Go's test cache would make every bug time out.
go clean -testcache
out=$(mktemp -d)
status=0
gremlins unleash --workers 2 --timeout-coefficient 10 --threshold-efficacy 100 "$package" |
  tee "$out/mutation.txt" || status=$?
missed='^ *(LIVED|NOT COVERED) '
if grep -qE "$missed" "$out/mutation.txt"; then status=1; fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "### Planted bugs in $package that no test noticed"
    grep -E "$missed" "$out/mutation.txt" || echo "None: every planted bug made a test fail."
  } >> "$GITHUB_STEP_SUMMARY"
fi
exit "$status"
