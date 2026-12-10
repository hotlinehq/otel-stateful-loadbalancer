# Model check of the spec

[TLA+](https://lamport.azurewebsites.net/tla/tla.html) is a language for describing an algorithm as states and steps. Its checker, TLC, tries every possible order of steps in a small model and reports any order that breaks a rule.

## The model

`RingSwitch.tla` models [../spec.md](../spec.md) with 2 senders, 3 receivers, 3 calls on 2 routing keys, and two ring changes (scale up from 2 to 3 receivers, then down again). One key moves to the new receiver and back.

Steps in the model: send and resend, switch ring, reply arrives, receiver handles a request (accept or refuse), receiver handles a fence call, receiver crash and restart, and for each proposer: read the store, propose, send fence calls, get a start token, open a started receiver, get a fence call's answer, commit.

Receivers never read the store (decisions 8 and 9 in [../decisions/store.md](../decisions/store.md)). The proposer fences them with fence calls: an empty request with the version header, answered 200 after the floor is raised; the proposer keeps the answers. A receiver that restarts is closed, floor 0, with a new start token; the proposer gets the token, reads the store, and opens it with a fence call carrying the version and the token.

The constant `Proposers` names the pods that may act as proposer. Only one should at a time, but a frozen proposer can wake up after another took over, so the model lets several act at once. Each one reads the store, decides, and writes with compare-and-swap: the write goes through only if the store still holds the two versions it read (the committed one and the pending one). Otherwise it reads again (decision 2).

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

Broken on purpose: all must fail on `OneWriter`.

| What is broken | Config | Result |
|---|---|---|
| Earlier draft: senders vote, receivers learn the version from headers | `vote.cfg` | Fails |
| A receiver answers a fence call without raising its floor | `break-ackFirst.cfg` | Fails |
| A receiver restarts open, floor 0 | `break-blindRestart.cfg` | Fails |
| A receiver restarts open, with the floor it had before (kept on disk) | `break-diskFloor.cfg` | Fails after 13 steps |
| A live receiver is reported as gone, so the commit does not wait | `break-falseGone.cfg` | Fails after 8 steps |
| A sender puts the newest version on a request routed with an older ring | `break-mixedHeader.cfg` | Fails after 14 steps |
| A proposer writes the store without checking the versions it read (two proposers) | `break-blindWrite.cfg` | Running |
| A started receiver opens on any start token, even an old one (one proposer, two restarts) | `break-closedStart.cfg` | Fails after 19 steps |

`break-blindWrite.cfg` uses `CONSTRAINT SmallNet` (at most one message of each kind in flight) and `break-closedStart.cfg` uses `SmallNetTwoFenceCalls` (room for two fence calls), so they finish in minutes; a found failure is real either way. The real algorithm is never checked with a limit. A limit can also hide a failure: under `SmallNet`, `break-closedStart.cfg` searched all 214 million states and found nothing, because its failure needs two fence calls on the wire at once. A broken check that finds nothing under a limit proves nothing.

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

Each full run takes about half an hour on 4 cores (two proposers: 24 minutes); `break-blindWrite.cfg` takes about 8 minutes, the other broken ones seconds. `-lncheck final` checks the "in the end" rules once, after all states are found. `-deadlock` turns off the report for the normal end state, where everything is saved and nothing is left to do.

## What it does not cover

- It checks the algorithm, not the Go code. The code needs its own fault tests (frozen sender, killed proposer, restarting receiver).
- The store is modelled as correct, and each write as one atomic compare-and-swap. A store that cannot check and write as one step breaks this.
- Small sizes only. The rules do not depend on the sizes, but that is an argument, not a proof.
