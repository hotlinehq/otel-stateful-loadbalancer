#!/usr/bin/env bash
# mutation.sh plants small bugs in one package's code, one at a time, and
# runs the package's tests against each: a bug no test notices "lives", and
# marks a case nobody tests (as in Hotline, docs/decisions/scaffold.md).
#
#   usage: mutation.sh <package>, such as ./ring or ./store/kube
#
# A package with its own go.mod is its own module, and runs from its own
# folder, as only its own tests can reach its code. Folders under a package
# that are their own module, and folders of test helpers (kubetest), are
# left out: their code is planted in by their own job, or is not product
# code.
#
# It fails when a planted bug lives, and lists each one in the job summary
# when it runs on GitHub. A bug on a line no test runs ("not covered") does
# not fail it: make cover already fails on any line in a function no test
# runs, and Go works out a constant before any test, so a constant always
# reads as not covered (docs/decisions/scaffold.md).
set -euo pipefail
package=$1
cd "$(git rev-parse --show-toplevel)"
target=$package
if [ -f "$package/go.mod" ]; then
  cd "$package"
  target=.
fi
exclude=()
while IFS= read -r module; do
  # Gremlins matches paths inside the package, such as kube/kube.go.
  folder=${module#"$target"/}
  folder=${folder%/go.mod}
  exclude+=(--exclude-files "^${folder}/")
done < <(find "$target" -mindepth 2 -name go.mod)
exclude+=(--exclude-files 'kubetest/')
# Gremlins times each planted bug against one run of the tests, so a run
# from Go's test cache would make every bug time out.
go clean -testcache
out=$(mktemp -d)
status=0
gremlins unleash --workers 2 --timeout-coefficient 10 --threshold-efficacy 100 \
  "${exclude[@]}" "$target" | tee "$out/mutation.txt" || status=$?
lived='^ *LIVED '
if grep -qE "$lived" "$out/mutation.txt"; then status=1; fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "### Planted bugs in $package that no test noticed"
    grep -E "$lived" "$out/mutation.txt" || echo "None: every planted bug made a test fail."
  } >> "$GITHUB_STEP_SUMMARY"
fi
exit "$status"
