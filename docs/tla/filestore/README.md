# Model check: deleting old files in a file store

`FileChain.tla` asks one question about a ring store kept in a folder (local, or NFS 4.1): can old change files, and later the marks that guard their deletion, be deleted while writers and readers run, so that no writer confirms a write no one will read and no reader answers an old state?

The store is built on the boundary chain below (`store/folder`, store decision 30). This first model, with delete marks and a time limit, is kept as the record of why clocks were dropped. Both models are kept apart from `../RingSwitch.tla`, which needs no change for this store, and is not part of `make tla-safety`.

## Words

- **Change file**: one file per swap, named by a count: 1, 2, 3, ...
- **Link**: giving a finished file its final name. The file system refuses it if a file already has the name, in one step. That is the store's compare-and-swap.
- **Stray**: a file made under a name that was deleted before. A writer that read file 1, paused while files 2 to 5 were made and 1 and 2 deleted, can then make 2 again.
- **Delete mark**: a file that says "this block of numbers is being deleted".
- **Age**: how long ago a process began its read, or a mark's block last lost a file.

## The rule checked

Numbers are grouped in blocks (2 in the model, about 100 in the store).

1. **Every read starts from a listing of the folder**, at the highest name, and walks forward while the next name exists. The newest real file is always the highest name; a stray only ever has an old one.
2. **The cleaner** reads the newest number, and marks a block only once the newest is `Keep` numbers past the block's end. It creates the mark first, then deletes the block's files.
3. **A writer**, after its link, looks for its new file's block mark. None means the name was never freed, so the write is real. A mark means it may be a stray: it reports an unknown result and leaves the file for the cleaner. A writer never removes a file.
4. **A reader** trusts the file it reached only if neither its block nor the next number's block is marked.
5. **Time limit**: every read and swap must finish within `Limit` of the start of its read. Past it, a reader starts again and a writer gives up.
6. **Wipe**: the cleaner wipes a mark once its block holds no file and the block's last delete is `Wait` old. Any process that read a file of the block read it before that delete, so it is past its limit when `Wait > Limit`.

In the model, ages count on one clock (`Tick`). The store counts each on its own machine's boot-time clock, which needs clocks to tick at about the same speed.

## Rules checked in every state

- `NoStrayConfirmed`: every confirmed write is the first file ever made under its name.
- `ReadIsFresh`: a finished read is not older than the newest write confirmed when it began, and is never a stray.
- `NewestKept`: the newest real file is never deleted.

## Results (2026-12-16)

Model size: 2 writers, 1 reader, 1 cleaner, blocks of 2, `Keep = 1`, `Limit = 1`, `Wait = 2`, at most one stray per name (`OneStrayEach`, so the number of states is finite).

| Check | Config | Result |
|---|---|---|
| The rule, files 1 to 5 | `safety.cfg` | No error in the first 86 million distinct states (15 minutes on 4 cores, not finished); full run on GitHub's runner by hand |
| The rule, files 1 to 4 | `safety-small.cfg` | No error in the first 27 million distinct states (not finished); full run on GitHub's runner by hand |
| No check after the link | `break-noCheck.cfg` | A stray is confirmed |
| Delete before the mark is made | `break-deleteFirst.cfg` | A read answers a deleted, then remade, file |
| No time limit | `break-noLimit.cfg` | A read answers an old file after its mark was wiped |
| Wait no longer than the limit | `break-shortWait.cfg` | The same |

Three earlier drafts failed and were changed:

- **Check that the file read is unchanged, delete lowest first**: lost the whole ring. Writer A makes 2 from 1, writer B makes 3 from 2, the cleaner deletes 1; A removes its 2, then B removes its 3. So a writer never removes a file.
- **Wipe a mark a fixed time after it was made**: a reader that starts after the mark, while an old file of the block still exists, read it; the file is deleted, the mark wiped, and the reader, still in time, answers it. So the wait counts from the block's last delete.
- **Start a read at a hint file holding a recent number**: a hint can be very old (or missing), and the read starts inside a block whose mark is gone. So every read starts from a listing.

## The boundary chain: the same cleanup with no clocks

`BoundaryChain.tla` checks a second rule, after SlateDB's [RFC 0026](https://github.com/slatedb/slatedb/blob/main/rfcs/0026-garbage-collector-boundary.md), which found the same stray-file problem in its own numbered metadata files. It replaces the delete marks and the time limit:

1. **The boundary** says "change files up to B may be deleted". Each boundary is an empty file named by its value, such as `ring.boundary.6`, and the boundary is the highest such name, so one listing shows it. Cleanup always keeps the highest two, so the boundary never goes down. A file system has no "overwrite only if unchanged", so one boundary file replaced in place could go back (`boundary-break-overwrite.cfg`).
2. **A cleaner** lists the folder and wants the boundary at newest minus `Keep`. If that is higher, it creates the boundary file of that value; a name already taken holds the same value. It deletes change files only up to a boundary it listed or created, and deletes boundary files below the second highest it knows of. A paused cleaner that makes an old, lower boundary file does no harm: that name is not the highest.
3. **A writer**, after its link, lists the boundary: at or below it is a conflict.
4. **Every read** lists the folder, walks forward from the highest change file listed while the next name exists, lists the boundary again, and trusts only a file above it.

Each step of the model is one call to the file system: a listing, a read, a create or a delete of one name. Only the writer's confirm makes no call. So the code can make the same calls in the same order, and a trace check can follow it.

Any number of cleaners and writers may pause for any time: no clocks. Model size: 2 writers, 2 cleaners, 1 reader, `Keep = 1`.

Three choices keep the model small without hiding a mistake. A process that goes idle forgets what it read, since its next read starts over. A cleaner may delete the files it is allowed to in any order, which covers the code's lowest-first order too. The model keeps only the newest confirmed number and whether a stray was ever confirmed, not every confirmed write. Each broken config still fails.

| Check | Config | Result |
|---|---|---|
| The rule, files 1 to 5 | `boundary-safety.cfg` | To run on GitHub's runner by hand (an earlier, larger version of this model passed: 158,042,656 distinct states, 59 minutes) |
| The rule, files 1 to 4 | `boundary-safety-small.cfg` | Passes: 21,002,562 distinct states, 7 minutes on 4 cores |
| No check after the link | `boundary-break-noCheck.cfg` | A stray is confirmed |
| Delete before the boundary is raised | `boundary-break-deleteFirst.cfg` | A read answers an old file |
| One boundary file, replaced without a check | `boundary-break-overwrite.cfg` | The boundary goes down |
| The boundary read from the lowest name | `boundary-break-lowestName.cfg` | The boundary goes down |

`BoundaryNeverDown` is checked in every step: the boundary never goes down.

## The trace check: the code never drifts from the model

As for the ring (`../trace/README.md`), the real code is checked against the model. `store/folder/tracecheck` runs the real chain code (`store/folder/chain`) in a world with two writers, two cleaners and a reader, each in its own goroutine. Every file system call waits for a seeded scheduler, which picks who goes next and writes one line per call to a trace file. `BoundaryChainTrace.tla` then follows each trace: every line must be a step the model allows, with the same files and boundaries after it.

The check must also refuse code that is wrong: a broken world hides the boundary files from writers, so a writer misses a conflict, and its traces must be refused.

```
docs/tla/filestore/trace-check.sh 200
```

Result: the model follows all 200 traces of the real chain, and refuses all 5 broken ones (3 minutes on 4 cores). `make tla-trace` runs it next to the ring's trace check.

## Run it

By hand on GitHub: Actions, `tla`, Run workflow, pick the branch and `model: filestore`. Each config runs as its own job on GitHub's runner.

On a machine, from the repository root:

```
make docs/tla/tla2tools.jar
docs/tla/filestore/check.sh safety.cfg
```

`safety*.cfg` must report no error. Each `break-` config must find a broken rule.

## What it does not cover

- The ring's own rules: they are `../RingSwitch.tla`'s, and this store meets its three assumptions (one-step compare-and-swap, fresh reads, no lost confirmed write).
- The proposer lease (a second chain of the same code, so the same rule holds for it; its timing is tested in Go), and crashes: a crash is a process that stops taking steps, which the checker already tries.
- Clocks that tick at different speeds: one clock in the model.
- One cleaner. A second one only adds marks and deletes that the rule allows, and resets the wait.
