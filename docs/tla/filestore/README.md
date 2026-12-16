# Model check: deleting old files in a file store

`FileChain.tla` asks one question about a ring store kept in a folder (local, or NFS 4.1): can old change files be deleted while writers and readers run, so that no writer confirms a write no one will read and no reader answers an old state?

The store is not built. Its requirements are `stateful-lb-fs-store/requirements.md` in the project files (store decision 30). This model is kept apart from `../RingSwitch.tla`, which needs no change for this store, and is not part of `make tla-safety` or the `tla` workflow.

## Words

- **Change file**: one file per swap, named by a count: 1, 2, 3, ...
- **Link**: giving a finished file its final name. The file system refuses it if a file already has the name, in one step. That is the store's compare-and-swap.
- **Stray**: a file made under a name that was deleted before. A writer that read file 1, paused while files 2 to 5 were made and 1 and 2 deleted, can then make 2 again.
- **Delete mark**: a file that says "this block of numbers is being deleted". Delete marks are never deleted.
- **Hint**: a file holding a recent number, where a reader starts. It is replaced without a check, so it may go back.

## The rule checked

Numbers are grouped in blocks (2 in the model, about 100 in the store).

1. The cleaner reads the newest number, and marks a block only once the newest is `Keep` numbers past the block's end. It creates the block's delete mark first, then deletes files in that block, in any order.
2. A writer, after its link, looks for the delete mark of its new file's block. None means the name was never freed, so the write is real. A delete mark means it may be a stray: the writer removes its own file and reports an unknown result.
3. A reader walks forward from the hint while the next name exists, then trusts the last file only if neither its block nor the next number's block has a delete mark. Otherwise it starts again from the highest file in a listing.

A writer may have read any file that ever existed, however stale: the check after the link decides, not the read.

## Rules checked in every state

- `NoStrayConfirmed`: every confirmed write is the first file ever made under its name.
- `ReadIsFresh`: a finished read is not older than the newest write confirmed when it began, and is never a stray.
- `NewestKept`: the newest real file is never deleted or removed.

## Results (2026-12-16)

Model size: 2 writers, 1 reader, 1 cleaner, files 1 to 5, blocks of 2, `Keep = 1`, at most one stray per name (`OneStrayEach`, so the number of states is finite).

| Check | Config | Result |
|---|---|---|
| The rule above | `safety.cfg` | No error, 14,121,326 distinct states, 2 minutes on 4 cores |
| No check after the link | `break-noCheck.cfg` | A stray is confirmed, after 15 steps |
| Delete before the delete mark is made | `break-deleteFirst.cfg` | A read answers a deleted, then remade, file, after 16 steps |
| The earlier draft: check that the file read is unchanged, delete lowest first | `break-parentCheck.cfg` | The whole ring is lost, after 14 steps |

The earlier draft fails in a way it was not written for: writer A makes file 2 from 1, writer B makes 3 from 2, the cleaner deletes 1. A finds its parent gone and removes its 2, then B finds its parent gone and removes its 3: no file is left. A writer must never remove a file because of a check that a real file can fail.

## Run it

From this folder, with `tla2tools.jar` one folder up (`make docs/tla/tla2tools.jar` from the repository root):

```
java -XX:+UseParallelGC -cp ../tla2tools.jar tlc2.TLC -deadlock -workers auto -config safety.cfg FileChain.tla
```

`safety.cfg` must report no error. Each `break-` config must report a violated invariant.

## What it does not cover

- The ring's own rules: they are `../RingSwitch.tla`'s, and this store meets its three assumptions (one-step compare-and-swap, fresh reads, no lost confirmed write).
- The proposer lease, the hint's own writes, and crashes: a crash is a process that stops taking steps, which the checker already tries.
- Small sizes only. Two cleaners are not modelled; a second one only adds marks and deletes that the rule allows anyway.
