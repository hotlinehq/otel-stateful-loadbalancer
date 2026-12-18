# Model check: keeping and replaying parts

`Replay.tla` asks one question: when a stateful service keeps its state in memory only, and the senders keep each part for a while after the 200 and send it again on a change, does the stateful service always get a sender's kept parts back before that sender's new ones, and does it get them all in the end?

It is kept apart from `../RingSwitch.tla`, so the full checks there keep their size. That model already shows that a ring change never gives a key two owners, with every order of the proposer's calls; here the proposer is one step per write and per call, to stay small.

## Words

- **Part**: one queued piece of a batch, for one shard and one signal.
- **Kept part**: a part a sender keeps on its disk after the 200, until its retention runs out.
- **Replay**: a sender sends its kept parts of a shard again, oldest first, each call marked `x-ring-call: replay`, before any new part of that shard.
- **Start token**: the random value a ring guard picks each time it starts.

## What the model holds

- Two senders with `MaxParts` parts each (2 for the state rules, 1 for the "in the end" rules), of one shard; two receivers; the shard moves from c1 to c3 and back.
- A receiver: the ring guard and the stateful service behind it. Its memory, the parts it holds, is emptied by a restart.
- A sender keeps on its disk how far its parts were delivered, its oldest kept part, and the receiver and start token it last finished a replay to. A sender restart loses only its memory: the start tokens it knew and who it was sending to.
- The steps: a sender reads the ring, learns a receiver's start token (its probe every 2 seconds, or any answer), aims at the owner (and goes back to its oldest kept part unless it already finished a replay to that very owner and start), sends, lets a kept part run out, restarts. A receiver handles a call (its 200 reaches the sender in the same step, or is lost), crashes, restarts. The proposer proposes, fences, commits and opens.
- A data call carries the start token the sender knows; the ring guard refuses one with another token.

## Rules checked

In every state:
- `ReplayBeforeNew`: no receiver takes a new part from a sender while it misses an earlier part that sender still keeps.
- `OnlyCountedPartsAreReplayed`: a call marked as a replay carries a part some receiver already took as new, so no part goes uncounted.

About the end of every run:
- `AllDelivered`: every part is delivered.
- `RebuiltInTheEnd`: the owner of the last ring is up and open, and holds every part the senders still keep, also from a sender with nothing new to send.

## Broken-rule checks

Each `break-` config leaves one rule out; the checker must find a broken rule (results below). It shows the rule is needed, and that the model can notice when it is missing.

## Results (2026-12-18, 4 cores)

The real rules: both must pass.

| Check | Config | Size | Distinct states | Result |
|---|---|---|---|---|
| Both state rules; kept parts may run out | `safety.cfg` | 2 parts per sender, 1 crash | 154.8 million | No error (45 minutes) |
| Both "in the end" rules | `live.cfg` | 1 part per sender, 1 crash | 1.4 million | No error (2 minutes) |

Broken on purpose: each must find a broken rule.

| What is left out | Config | Result |
|---|---|---|
| The ring guard takes a data call whatever start token it carries | `break-noToken.cfg` | `ReplayBeforeNew` fails within 9 steps |
| A sender never goes back to its kept parts | `break-noReplay.cfg` | `ReplayBeforeNew` fails within 11 steps |
| A sender that restarts goes on with new parts, as if its last replay had finished | `break-resumeBlind.cfg` | `ReplayBeforeNew` fails within 14 steps |
| A sender learns a start token only while it has a part waiting (no probe) | `break-noProbe.cfg` | `RebuiltInTheEnd` fails: a quiet sender never replays to a restarted receiver |

"Crash" counts receiver and sender crashes together. An earlier version of the model, with 2 crashes and answers as their own step, passed 27 million states with no error and was still growing when it was stopped. 2 crashes need a bigger machine or more time: the `tla` workflow, model `replay`, on GitHub's runner. The live checks use 1 part per sender, so a sender is quiet once its part is delivered: the case the probe is for. With 2 parts the first live check had passed 8 million states, and checking "in the end" rules over that many takes hours.

A 200 reaches its sender in the same step as the receiver's handling, or never. The sender uses an answer only while it still sends that part to that receiver and start, so a late answer is the same as a lost one, or as one in time followed by the sender's own later steps. With answers as their own step, the safety check with 1 crash grew past 25 million states with no end in sight; this way it ends at 155 million.

## Run it

`docs/tla/replay/check.sh safety.cfg` runs one config and says whether it gave the answer it must. It needs `docs/tla/tla2tools.jar` (`make docs/tla/tla2tools.jar`).

## What it does not cover

- One shard and one signal. Shards and signals each have their own queue and their own replay, so more of them only repeat the same steps.
- Refiling by a new shard count. A refile happens before the sender uses the new ring, and the new count comes with a new ring version, so every shard is aimed afresh.
- The proposer's own orders of calls: `../RingSwitch.tla`.
- Senders with retention off next to senders with it on. A sender with retention off keeps no parts and sends no start token, so it has nothing to replay and the rule "replay before new" holds for it trivially.
