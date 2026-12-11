# Model check: repairing the ring after the store loses a write

`RingRepair.tla` asks one question: if the store loses a write it already confirmed, can the proposer repair the ring on its own and still never give a key two owners? A store can lose a write when Redis fails over to a replica, or when a database is restored from a backup. The model treats that as any store going back, not only Redis.

**Outcome (2026-12-11): not used.** The ring store must never lose a confirmed write instead (store decision 27 in [../../decisions/store.md](../../decisions/store.md)). The results below are kept for a store that can lose writes, should one ever be needed.

It is kept apart from `../RingSwitch.tla`, so the full checks there stay as they are, and it is not part of `make tla-safety` or the `tla` workflow.

## Words

- **Floor**: the lowest ring version a receiver still accepts.
- **Fence**: a call from the proposer that raises a receiver's floor.
- **Proposer**: the sender that writes ring changes.
- **Jump** (option C): when a receiver's floor is above everything in the store, the proposer writes a fresh ring at the highest floor + 1 with the receivers it wants, fences, then commits. This is a second kind of write next to the usual "version + 1".

## What the model adds to RingSwitch.tla

- The store holds a version and its receivers. After a lost write, the same version number can come back with other receivers. Senders keep the ring they last read.
- `LoseWrite`: the store goes back to any state it held before, including empty.
- Service discovery is a variable. A scaled-down receiver is no longer wanted, but it keeps running until it stops.
- To stay small, a fence call and an open call are one step each. The orders in which those calls wait on the network are checked in `RingSwitch.tla`.

Model size: 2 senders, 3 receivers (c3 is scaled up and down), 2 calls on one key, 1 proposer, at most 1 lost write.

## Results (2026-12-11)

Option C as first described is not safe. It is safe in this model with five extra rules. Each `break-` check leaves one rule out, and the checker finds two owners for a key:

| Rule | Check without it | What goes wrong |
|---|---|---|
| Some repair at all | `break-noRepair.cfg`, 25 steps | The store goes back, the proposer reuses version 2 with other receivers, and two senders send version 2 to two owners. |
| 1. A jump fences every receiver that service discovery does not report gone, wanted or not | `break-forgotten.cfg`, 21 steps | The lost ring added c3, then c3 was scaled down. Nobody remembers c3, so the jump does not fence it, and a slow sender still on the lost ring reaches it. This is the gap we suspected. |
| 2. A fence reply says the receiver's floor. A jump commits only if every floor was below its version, otherwise it jumps again, higher | `break-staleFloor.cfg`, 23 steps | The proposer heard the floors before the loss, so it jumps to a version some receivers already hold. |
| 3. A confirmation counts only for the pending ring it was sent for | `break-oldAcks.cfg`, 19 steps | Confirmations for an earlier "version 2" count for the jump's "version 2", so it commits without fencing. |
| 4. Floors survive a restart: kept on disk, and the receiver still starts closed | `break-memFloor.cfg`, 18 steps | A receiver that restarts forgets its floor, so the proposer opens it at the store's old version. |
| 5. A commit waits for a down receiver until it is back and confirmed (store decision 22 already says this) | `break-skipDown.cfg`, 16 steps | Both old receivers are down at the commit, so nobody remembers the lost version. |

Rule 4 is not the floor on disk that store decision 9 turned down. There (`../break-diskFloor.cfg`), the floor on disk replaces the closed start: the receiver comes back open. Here, the receiver still starts closed and opens only with its new start token. The floor on disk is extra memory and never opens anything. The full check of the core algorithm with the floor file, `../floorfile-safety.cfg` (every network order, 2 crashes), passes.

With all five rules:

| Check | Crashes | Highest version | Distinct states | Time on 4 cores | Result |
|---|---|---|---|---|---|
| `noCrash.cfg` (rules 1 to 3) | 0 | 5 | 7.5 million | 4 minutes | No error |
| `safety.cfg` (rules 1 to 5) | 2 | 4 | 116 million | 36 minutes | No error |

`fenceOldOnly.cfg` asks whether a usual change must also fence the new ring's receivers. It was stopped after 25 million states with no error found, so the question is still open. Rules 4 and 5 rely on at least one receiver that is not gone still remembering the lost version. If every receiver of the lost ring and of the ring before it is gone, nothing remembers it. This model never reports a receiver gone, so it does not test that case.

Rules 4 and 5 matter for option B too, the option that stops and waits for a person. B finds a lost write by the same floors, so B also needs floors that survive a restart.

## Removed receivers that keep running (2026-12-11)

In the model a receiver removed from service discovery keeps running, and rule 1 fences it. Real code cannot list such a receiver with a file, DNS or a fixed list, so two weaker forms were checked by hand (the model changes were not kept):

- The jump fences only the receivers in the store and in service discovery, and a removed receiver stops for good some time after no ring in the store holds it: **two owners in 21 steps.** The jump's own ring is the change that removes the receiver, and a slow sender on the lost ring reaches it before it stops.
- The same, and the jump also fences every receiver the proposer has called before, from its memory: no error in 41 million states before the run was stopped. It still fails if the proposer restarts during a repair, as its memory goes with it.

That is why the repair was dropped in favour of a store that never loses a confirmed write.

## Run it

From this folder, with `tla2tools.jar` one folder up (see `../README.md`):

```
java -XX:+UseParallelGC -cp ../tla2tools.jar tlc2.TLC -deadlock -workers auto -config safety.cfg RingRepair.tla
```

Every `break-` config must report `Invariant OneWriter is violated`. `noCrash.cfg` and `safety.cfg` must report no error.

## What it does not cover

- One proposer and one lost write. Two proposers, and a second loss during the repair, are not checked.
- No receiver is ever reported gone (see the open question above).
- Small sizes only, as in `RingSwitch.tla`.
