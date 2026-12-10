#!/usr/bin/env bash
# check.sh runs the model checker on one config of RingSwitch.tla and says
# whether it gave the answer that config must give:
#   - vote.cfg and break-*.cfg break a rule on purpose: the checker must find
#     two writers (OneWriter violated);
#   - every other config is the real algorithm: the checker must end with no
#     error.
# The checker's progress shows as it runs and is kept in <config>.log.
# TLA_STATES_DIR, when set, is the folder for the states the checker has
# seen, which can grow to tens of gigabytes; by default they go in states/.
#
# Usage: docs/tla/check.sh break-blindWrite.cfg
set -uo pipefail

config=${1:?usage: check.sh <config>.cfg}
cd "$(dirname "$0")"
test -f "$config" || { echo "$config: no such config"; exit 1; }

# vote.cfg ends in a state with nothing left to do, which is the failure it
# must show; the others end there normally, so -deadlock turns that report off.
flags=(-deadlock)
case $config in
  vote.cfg) flags=() ;;
  *-live.cfg) flags+=(-lncheck final) ;;
esac
if [ -n "${TLA_STATES_DIR:-}" ]; then
  flags+=(-metadir "$TLA_STATES_DIR")
fi

echo "$config: checking"
# The checker's makers recommend the parallel memory cleaner; Java's default
# one is slower for it. By default Java also takes only a quarter of the
# machine's memory, and the checker spills to disk once that is full. Both
# together made it 1.7 times as fast on a 4-core, 16 GB machine.
java -XX:+UseParallelGC -XX:MaxRAMPercentage=75 -cp tla2tools.jar \
  tlc2.TLC "${flags[@]}" -noGenerateSpecTE -workers auto \
  -config "$config" RingSwitch.tla 2>&1 | tee "$config.log"
status=${PIPESTATUS[0]}

# A run cut short by the machine says so, rather than as a wrong answer.
if grep -q 'No space left on device' "$config.log"; then
  echo "$config: ran out of disk"; exit 1
fi
if grep -q 'OutOfMemoryError' "$config.log"; then
  echo "$config: ran out of memory"; exit 1
fi

case $config in
  vote.cfg | break-*.cfg)
    grep -q 'Invariant OneWriter is violated' "$config.log" ||
      { echo "$config: did not find two writers"; exit 1; }
    echo "$config: finds two writers, as it must" ;;
  *)
    [ "$status" -eq 0 ] || { echo "$config: the checker stopped with an error, see the log above"; exit 1; }
    echo "$config: passes every rule, as it must" ;;
esac
