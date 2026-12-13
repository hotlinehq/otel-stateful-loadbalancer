# Model check of the spec

[TLA+](https://lamport.azurewebsites.net/tla/tla.html) is a language for describing an algorithm as states and steps. Its checker, TLC, tries every possible order of steps in a small model and reports any order that breaks a rule.

For a plain explanation with diagrams of what fencing protects and how each part recovers from a crash, read [fencing.md](fencing.md).

## The model

`RingSwitch.tla` models [../spec.md](../spec.md) with 2 senders, 2 receivers, 2 calls on one routing key, and two ring changes (scale up from 1 to 2 receivers, then down again). One key moves to the new receiver and back.

Steps in the model: send and resend, switch ring, reply arrives, receiver handles a request (accept or refuse), receiver handles a fence call, receiver crash and restart, and for each proposer: read the store, propose, send fence calls, get a start token, open a started receiver, get a fence call's answer, commit.

Receivers never read the store (decisions 8 and 9 in [../decisions/store.md](../decisions/store.md)). The proposer fences them with fence calls: an empty request with the version header, answered 200 after the floor is raised; the proposer keeps the answers. In the model an answer reaches the proposer in the same step (the comment on `HandleFence` says why that is safe). A receiver that restarts is closed, floor 0, with a new start token; the proposer gets the token, reads the store, and opens it with a fence call carrying the version and the token.

The constant `Proposers` names the pods that may act as proposer. Only one should at a time, but a frozen proposer can wake up after another took over, so the model lets several act at once. Each one reads the store, decides, and writes with compare-and-swap: the write goes through only if the store still holds the two versions it read (the committed one and the pending one). Otherwise it reads again (decision 2).

The constant `FenceAll` widens the fence call to what the code does: the code fences every receiver it knows every 2 seconds, at the version it read, whether or not a change is pending, which is how it learns which receivers are up (store decision 13). With `FenceAll = FALSE` a proposer fences only the receivers of the ring in use, at the pending version, until each answers. The trace check ([trace/README.md](trace/README.md)) needs `FenceAll = TRUE`; `fenceall-safety.cfg` checks the rules with it.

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

## Results

Re-run after the change to fence calls and start tokens (2026-12-09). The full checks of the real algorithm are running; their numbers follow.

The real algorithm (`Break = "none"`): all must pass.

| Check | Config | Crashes allowed | Distinct states | Result |
|---|---|---|---|---|
| The four state rules and `NeverGoesDown` | `fence-safety.cfg` | 2 | | Running |
| `ChangesFinish`, `AllSaved` | `fence-live.cfg` | 1 | | Running |
| The four state rules and `NeverGoesDown`, two proposers | `cas-safety.cfg` | 1 | | Running |
| The four state rules and `NeverGoesDown`, receivers keep their floor in a file (`FloorFile`) | `floorfile-safety.cfg` | 2 | 13.9 million | No error (5 minutes, 2026-12-11) |
| The four state rules and `NeverGoesDown`, a proposer fences any receiver at any time, as the code does (`FenceAll`) | `fenceall-safety.cfg` | 2 | | Running |

Broken on purpose: all must fail on `OneWriter`.

| What is broken | Config | Result |
|---|---|---|
| Earlier draft: senders vote, receivers learn the version from headers | `vote.cfg` | Fails after 8 steps |
| A receiver answers a fence call without raising its floor | `break-ackFirst.cfg` | Fails after 9 steps |
| A receiver restarts open, floor 0 | `break-blindRestart.cfg` | Fails after 9 steps |
| A receiver restarts open, with the floor it had before (kept on disk) | `break-diskFloor.cfg` | Fails after 9 steps |
| A live receiver is reported as gone, so the commit does not wait | `break-falseGone.cfg` | Fails after 7 steps |
| A sender puts the newest version on a request routed with an older ring | `break-mixedHeader.cfg` | Fails after 10 steps |
| A proposer writes the store without checking the versions it read (two proposers) | `break-blindWrite.cfg` | Fails after 21 steps |
| A started receiver opens on any start token, even an old one (one proposer, two restarts) | `break-closedStart.cfg` | Fails after 14 steps |

Two broken checks limit the network so they finish in minutes: `break-blindWrite.cfg` allows one message of any kind in flight (`OneMessageInFlight`), `break-closedStart.cfg` one request and up to two fence calls (`SmallNetTwoFenceCalls`). A found failure is real either way. The real algorithm is never checked with a limit. A limit can also hide a failure: with only one fence call in flight, `break-closedStart.cfg` searched all 214 million states and found nothing, because its failure needs two on the wire at once. A broken check that finds nothing under a limit proves nothing.

The safety checks (`fence-safety.cfg`, `cas-safety.cfg`, `break-blindWrite.cfg`) use `SYMMETRY ProposerAndSenderSymmetry`: the two proposers are interchangeable, and so are the two senders with their calls, so the checker visits one of each group of mirror-image states, a quarter of the work with two proposers. Only safety checks may use it; `fence-live.cfg` does not.

`FloorFile` is for a store that can lose a confirmed write: the receiver keeps its floor in a file across a restart, still starts closed, and opens only with its new start token. It is not `break-diskFloor.cfg`, where the kept floor replaces the closed start. Why it is needed: [repair/README.md](repair/README.md), rule 4.

## Shards

Since exporter decision 32 a ring places shards, groups of keys, and each sender keeps one queue per shard. The model needs no change for this: its one routing key stands for one shard, the owner a ring gives it may be any receiver, and its queue is a set, so the order in which a sender sends is already left free. The one new step in the code, refiling the queue when the shard count changes, happens before the sender uses the new ring and under a lock no send passes, so every request still carries the version of the ring that picked its owner, which `break-mixedHeader.cfg` shows must hold.

A receiver that owns no key in any ring can never accept a call, so the model has none: the scale up goes from 1 to 2 receivers. A proposer reads the store when it gets a start token, so the token is never paired with an older reading.

## Run it

`make tla-check CONFIG=fence-safety.cfg` runs one config and says whether it gave the answer it must: two writers for `vote.cfg` and `break-*.cfg`, no error for the rest. `make tla-break` and `make tla-safety` run each group. On GitHub, the `tla` workflow (Actions tab, Run workflow) runs every config as its own job, side by side. By hand:

```
curl -LO https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
java -cp tla2tools.jar tlc2.TLC -deadlock -workers 4 -config fence-safety.cfg RingSwitch.tla
java -cp tla2tools.jar tlc2.TLC -deadlock -lncheck final -workers 4 -config fence-live.cfg RingSwitch.tla
java -cp tla2tools.jar tlc2.TLC -deadlock -workers 4 -config cas-safety.cfg RingSwitch.tla
java -cp tla2tools.jar tlc2.TLC -workers 4 -config vote.cfg RingSwitch.tla
for c in break-*.cfg; do java -cp tla2tools.jar tlc2.TLC -deadlock -config $c RingSwitch.tla; done
```

`fence-safety.cfg` took about an hour and a half on 4 cores (210 million states) before the receiver that owns no key was dropped and the senders were swapped by symmetry; it is smaller now. The broken ones take seconds. `make tla-check` gives Java three quarters of the machine's memory and the parallel memory cleaner: by hand, add `-XX:+UseParallelGC -XX:MaxRAMPercentage=75` after `java`. `-lncheck final` checks the "in the end" rules once, after all states are found. `-deadlock` turns off the report for the normal end state, where everything is saved and nothing is left to do.

## What it does not cover

- It checks the algorithm, not the Go code. The trace check ([trace/README.md](trace/README.md)) checks runs of the proposer, the guard and the in-memory store against this model on every pull request; the rest of the code needs its own fault tests (frozen sender, killed proposer, restarting receiver).
- The store is modelled as correct, and each write as one atomic compare-and-swap. A store that cannot check and write as one step breaks this.
- Small sizes only. The rules do not depend on the sizes, but that is an argument, not a proof.
