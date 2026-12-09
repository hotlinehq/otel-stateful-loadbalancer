# Model check of the spec

[TLA+](https://lamport.azurewebsites.net/tla/tla.html) is a language for describing an algorithm as states and steps. Its checker, TLC, tries every possible order of steps in a small model and reports any order that breaks a rule.

## The model

`RingSwitch.tla` models [../spec.md](../spec.md) with 2 senders, 3 receivers, 3 calls on 2 routing keys, and two ring changes (scale up from 2 to 3 receivers, then down again). One key moves to the new receiver and back.

Steps in the model: send and resend, switch ring, reply arrives, receiver handles a request (accept or refuse), fence, acknowledge, receiver crash and restart, propose, commit.

A frozen or slow pod needs no step of its own: a pod that takes no step for a while is frozen, and the checker tries every such order. A lost reply is a reply that is never taken.

## Rules checked

- `OneWriter`: no receiver accepts a key after a newer owner already did.
- `NothingLost`: every call is on a sender's disk or saved by a receiver.
- `ChangesFinish`: the ring reaches the last version and stays there.
- `AllSaved`: every call is saved in the end.

The last two assume every pod that can take a step eventually does, and a bounded number of crashes.

## Results (2026-12-09, TLC 2026.12.06)

| Check | Config | Crashes allowed | Result |
|---|---|---|---|
| Spec: one writer, nothing lost | `fence-safety.cfg` | 2 | No violation. 14,969,528 distinct states, all explored. |
| Spec: changes finish, all calls saved | `fence-live.cfg` with `MaxCrashes = 0` | 0 | No violation. 696,747 distinct states, all explored. |
| Spec: changes finish, all calls saved | `fence-live.cfg` | 1 | Still running when this was written; no violation in the first 4.5 million states. |
| Earlier draft (senders vote) | `vote.cfg` | 0 | `OneWriter` is violated after 9 steps: a sender still on version 1 gets a call accepted by the old owner after the new owner accepted one. |

## Run it

```
curl -LO https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
java -cp tla2tools.jar tlc2.TLC -deadlock -workers 4 -config fence-safety.cfg RingSwitch.tla
java -cp tla2tools.jar tlc2.TLC -deadlock -workers 4 -config fence-live.cfg RingSwitch.tla
java -cp tla2tools.jar tlc2.TLC -workers 4 -config vote.cfg RingSwitch.tla
```

`-deadlock` turns off the report for the normal end state, where everything is saved and nothing is left to do.

## What it does not cover

- It checks the algorithm, not the Go code. The code needs its own fault tests (frozen sender, killed proposer, restarting receiver).
- The store is modelled as correct and atomic.
- Small sizes only. The rules do not depend on the sizes, but that is an argument, not a proof.
