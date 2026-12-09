# Model check of the spec

[TLA+](https://lamport.azurewebsites.net/tla/tla.html) is a language for describing an algorithm as states and steps. Its checker, TLC, tries every possible order of steps in a small model and reports any order that breaks a rule.

## The model

`RingSwitch.tla` models [../spec.md](../spec.md) with 2 senders, 3 receivers, 3 calls on 2 routing keys, and two ring changes (scale up from 2 to 3 receivers, then down again). One key moves to the new receiver and back.

Steps in the model: send and resend, switch ring, reply arrives, receiver handles a request (accept or refuse), fence, acknowledge, receiver crash and restart, and for each proposer: read the store, propose, commit.

The constant `Proposers` names the pods that may act as proposer. Only one should at a time, but a frozen proposer can wake up after another took over, so the model lets several act at once. Each one reads the store, decides, and writes with compare-and-swap: the write goes through only if the store still holds the two versions it read (the committed one and the pending one). Otherwise it reads again. This is the decision in [../decisions/store.md](../decisions/store.md) (decision 2). A receiver's acknowledgement is stored as the version it fenced at, as in the code.

A frozen or slow pod needs no step of its own: a pod that takes no step for a while is frozen, and the checker tries every such order. A lost reply is a reply that is never taken.

## Rules checked

In every state:
- `OneWriter`: no receiver accepts a key after a newer owner already did.
- `NothingLost`: every call is on a sender's disk or saved by a receiver.
- `OnlyOwnerGetsRequest`: a request only goes to the owner that its own version number names.
- `FencedBeforeCommit`: once version N is committed, every running receiver of ring N-1 refuses everything below N.

In every step:
- `NeverGoesDown`: versions and floors never go down.

About the end of every run:
- `ChangesFinish`: the ring reaches the last version and stays there.
- `AllSaved`: every call is saved in the end.

The last two assume every pod that can take a step eventually does, and a bounded number of crashes.

## Broken-rule checks

The constant `Break` breaks one rule of the spec on purpose. The checker must then find two writers. This shows that the rule is needed and that the model can notice when it is missing.

## Results (2026-12-09, TLC 2026.12.06)

The real algorithm (`Break = "none"`): all must pass.

| Check | Config | Crashes allowed | Distinct states | Result |
|---|---|---|---|---|
| The four state rules and `NeverGoesDown` | `fence-safety.cfg` | 2 | 14,969,528 (all) | Passed |
| `ChangesFinish`, `AllSaved` | `fence-live.cfg` with `MaxCrashes = 0` | 0 | 696,747 (all) | Passed |
| `ChangesFinish`, `AllSaved` | `fence-live.cfg` | 1 | 4,779,405 (all) | Passed |
| The four state rules and `NeverGoesDown`, two proposers | `cas-safety.cfg` | 1 | 81,442,266 (all) | Passed |

Broken on purpose: all must fail on `OneWriter`.

| What is broken | Config | Result |
|---|---|---|
| Earlier draft: senders vote, receivers learn the version from headers | `vote.cfg` | Fails after 8 steps |
| A receiver acknowledges before it fences | `break-ackFirst.cfg` | Fails after 9 steps |
| A receiver restarts without reading the store | `break-blindRestart.cfg` | Fails after 11 steps |
| A sender puts the newest version on a request routed with an older ring | `break-mixedHeader.cfg` | Fails after 11 steps |
| A live receiver is reported as gone, so the commit does not wait | `break-falseGone.cfg` | Fails after 7 steps |
| A proposer writes the store without checking the versions it read (two proposers) | `break-blindWrite.cfg` | Fails after 22 steps |

The `blindWrite` failure: proposer A moves the ring to version 2 and then 3 while proposer B is frozen, still having read version 1. B wakes up and writes "committed 1, pending 2", which puts the ring back on an old version. A receiver that restarts reads that, takes version 2 as its floor, and accepts an old version 2 request still on the network, while another receiver already owns that key at version 3.

## Run it

```
curl -LO https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
java -cp tla2tools.jar tlc2.TLC -deadlock -workers 4 -config fence-safety.cfg RingSwitch.tla
java -cp tla2tools.jar tlc2.TLC -deadlock -lncheck final -workers 4 -config fence-live.cfg RingSwitch.tla
java -cp tla2tools.jar tlc2.TLC -deadlock -workers 4 -config cas-safety.cfg RingSwitch.tla
java -cp tla2tools.jar tlc2.TLC -workers 4 -config vote.cfg RingSwitch.tla
for c in break-*.cfg; do java -cp tla2tools.jar tlc2.TLC -deadlock -config $c RingSwitch.tla; done
```

Each full run takes about half an hour on 4 cores (two proposers: 24 minutes); `break-blindWrite.cfg` takes about 8 minutes, the other broken ones seconds. `-lncheck final` checks the "in the end" rules once, after all states are found. `-deadlock` turns off the report for the normal end state, where everything is saved and nothing is left to do.

## What it does not cover

- It checks the algorithm, not the Go code. The code needs its own fault tests (frozen sender, killed proposer, restarting receiver).
- The store is modelled as correct, and each write as one atomic compare-and-swap. A store that cannot check and write as one step breaks this.
- Small sizes only. The rules do not depend on the sizes, but that is an argument, not a proof.
