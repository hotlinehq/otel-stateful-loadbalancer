#!/usr/bin/env bash
# check.sh runs the model checker on one config of FileChain.tla and says
# whether it gave the answer that config must give:
#   - break-*.cfg and boundary-break-*.cfg leave one rule out on purpose: the checker must find a
#     broken rule (an invariant violated);
#   - every other config is the real rule: the checker must end with no
#     error.
# The checker's progress shows as it runs and is kept in <config>.log.
# TLA_STATES_DIR, when set, is the folder for the states the checker has
# seen; by default they go in states/.
#
# Usage: docs/tla/filestore/check.sh safety.cfg
set -uo pipefail

config=${1:?usage: check.sh <config>.cfg}
cd "$(dirname "$0")"
test -f "$config" || { echo "$config: no such config"; exit 1; }
case $config in
  *Trace.cfg) echo "$config: is for the trace check, run make tla-trace"; exit 1 ;;
esac

# boundary-*.cfg configs are for BoundaryChain.tla, the others for
# FileChain.tla.
spec=FileChain.tla
case $config in boundary-*) spec=BoundaryChain.tla ;; esac

# The model has no end state, so -deadlock turns that report off.
flags=(-deadlock)
if [ -n "${TLA_STATES_DIR:-}" ]; then
  flags+=(-metadir "$TLA_STATES_DIR")
fi

echo "$config: checking"
java -XX:+UseParallelGC -XX:MaxRAMPercentage=75 -cp ../tla2tools.jar \
  tlc2.TLC "${flags[@]}" -noGenerateSpecTE -workers auto \
  -config "$config" "$spec" 2>&1 | tee "$config.log"
status=${PIPESTATUS[0]}

if grep -q 'No space left on device' "$config.log"; then
  echo "$config: ran out of disk"; exit 1
fi
if grep -q 'OutOfMemoryError' "$config.log"; then
  echo "$config: ran out of memory"; exit 1
fi

case $config in
  break-*.cfg | boundary-break-*.cfg)
    grep -Eq 'Invariant .* is violated|Action property .* is violated|Temporal properties were violated|Temporal property .* was violated' "$config.log" ||
      { echo "$config: did not find a broken rule"; exit 1; }
    echo "$config: finds a broken rule, as it must" ;;
  *)
    [ "$status" -eq 0 ] || { echo "$config: the checker stopped with an error, see the log above"; exit 1; }
    echo "$config: passes every rule, as it must" ;;
esac
