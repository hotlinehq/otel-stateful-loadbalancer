#!/usr/bin/env bash
# trace-check.sh runs the Go test in store/folder/tracecheck/, which writes
# one trace per seed of the real boundary chain, then has the model checker
# follow each trace through BoundaryChain.tla (README.md next to this file):
#   - every trace of the real code must be followed to its last line;
#   - every trace in broken/, from writers broken on purpose to list no
#     boundary files, must be refused.
# A refused trace names its seed and the first line the model cannot follow.
#
# Usage: docs/tla/filestore/trace-check.sh [seeds]   (default 200)
set -uo pipefail

seeds=${1:-200}
here=$(cd "$(dirname "$0")" && pwd)
tla=$(dirname "$here")
traces=$(mktemp -d)
mkdir -p "$traces/broken"
trap 'rm -rf "$traces"' EXIT

echo "writing the traces of $seeds seeds of the boundary chain"
(cd "$tla/../../store/folder" && FOLDER_TRACE_DIR="$traces" TRACE_SEEDS="$seeds" go test -count=1 ./tracecheck/) || exit 1

# follow checks one trace and prints one line: "followed <trace>", or
# "refused <trace>" with the line the model could not follow.
follow() {
  local out
  out=$(cd "$here" && TRACE=$1 java -XX:+UseParallelGC -DTLA-Library="$tla" \
    -cp "$tla/tla2tools.jar:$tla/CommunityModules-deps.jar" \
    tlc2.TLC -deadlock -noGenerateSpecTE -workers 1 -metadir "$(mktemp -d -p "$traces")" \
    -config BoundaryChainTrace.cfg BoundaryChainTrace.tla 2>&1)
  if grep -q 'the model cannot follow line' <<<"$out"; then
    echo "refused $1: $(grep -A 12 'the model cannot follow line' <<<"$out" | tr -s ' \n' ' ')"
  elif grep -q -E '^Error|^Exception' <<<"$out"; then
    echo "error $1: $(grep -A 4 -E '^Error|^Exception' <<<"$out" | tr -s ' \n' ' ')"
  else
    echo "followed $1"
  fi
}
export -f follow
export here tla traces

echo "following each trace through the model"
results=$(find "$traces" -maxdepth 2 -name 'seed-*.ndjson' | sort | xargs -P "$(nproc)" -I {} bash -c 'follow {}')

failed=0
real=$(grep -v "/broken/" <<<"$results")
broken=$(grep "/broken/" <<<"$results")
if grep -v '^followed' <<<"$real"; then
  echo "the model cannot follow these traces of the real code"
  failed=1
fi
if grep -v '^refused' <<<"$broken"; then
  echo "these traces of writers broken on purpose were not refused"
  failed=1
fi
[ "$failed" -eq 0 ] || exit 1
echo "the model follows all $(grep -c . <<<"$real") traces of the real chain, and refuses all $(grep -c . <<<"$broken") broken ones, as it must"
