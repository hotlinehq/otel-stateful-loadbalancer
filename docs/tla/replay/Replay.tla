-------------------------------- MODULE Replay --------------------------------
(*****************************************************************************)
(* A small model of keeping and replaying parts, for the TLC checker.        *)
(*                                                                           *)
(* WHAT IT ASKS                                                              *)
(*                                                                           *)
(* A stateful service keeps what it got in memory only. A sender keeps each  *)
(* part on its disk for a while after the 200. When the shard gets another   *)
(* owner, or its owner starts again with an empty memory, each sender sends  *)
(* its kept parts again, marked as replays, before any new part. The model   *)
(* asks: does the owner always hold a sender's kept parts before it takes a  *)
(* new part from that sender, and does it get them back in the end, also     *)
(* from a sender that has nothing new to send?                               *)
(*                                                                           *)
(* WHAT IT TAKES AS GIVEN                                                    *)
(*                                                                           *)
(* ../RingSwitch.tla checks that a ring change never gives a key two owners, *)
(* with every order of the proposer's calls. Here the proposer is one step   *)
(* per write and per call, so the model stays small: fence a receiver,       *)
(* commit, open a started receiver. How to read the notation is explained at *)
(* the top of ../RingSwitch.tla.                                             *)
(*                                                                           *)
(* NAMES                                                                     *)
(*                                                                           *)
(*   Part: one queued piece of a batch. The model has one shard and one      *)
(*   signal; each sender has MaxParts parts of it, numbered from 1.          *)
(*   Start token: the value a receiver picks each time it starts. The model  *)
(*   counts starts; the real receiver picks a random value.                  *)
(*****************************************************************************)

EXTENDS Naturals, FiniteSets, TLC

\* Values given from outside, in the .cfg file next to this one:
\*   MaxCrashes = how many crashes the checker may try in one run, receivers
\*                and senders together. A limit keeps the states finite.
\*   Expires    = TRUE: a kept part may be deleted at any moment after its
\*                200, as when its retention ran out. FALSE: parts are kept
\*                for the whole run.
\*   Break      = "none" for the real rules. Any other value leaves ONE rule
\*                out on purpose, to show that the rule is needed: the
\*                checker must then find a broken rule.
\*                  "noToken"     the receiver takes a data call whatever
\*                                start token it carries
\*                  "noReplay"    a sender never goes back to its kept parts
\*                  "resumeBlind" a sender that restarts goes on with new
\*                                parts, as if its last replay had finished
\*                  "noProbe"     a sender learns a receiver's start token
\*                                only while it has a part waiting to go out
\*   MaxParts   = how many parts of the shard each sender has, numbered
\*                from 1. With 2, one can be delivered while the other
\*                still waits, so every case of "kept" and "new" shows up.
\*                With 1, a sender is quiet once its part is delivered.
\*   sa, sb     = the names of the two senders, given as plain names
\*                (sa = sa) so the checker may swap them (SenderSymmetry).
CONSTANTS MaxCrashes, Expires, Break, MaxParts, sa, sb

(*****************************************************************************)
(* THE TINY WORLD                                                            *)
(*****************************************************************************)

Senders == {sa, sb}
Receivers == {"c1", "c3"}

Parts == 1..MaxParts

\* The ring goes through three versions, as in RingSwitch.tla: the shard
\* moves from c1 to c3 and back to c1.
MaxVer == 3
Members == <<{"c1"}, {"c1", "c3"}, {"c1"}>>
Owner == <<"c1", "c3", "c1">>

\* No receiver and no start: what a sender that just started aims at.
Nowhere == <<"none", 0>>

(*****************************************************************************)
(* PART 1: VARIABLES                                                         *)
(*****************************************************************************)

VARIABLES
  \* --- the store ---
  current,     \* the committed ring version
  next,        \* a proposed version that is not committed yet; 0 means none

  \* --- each receiver: the ring guard and the stateful service behind it ---
  up,          \* up[p] is TRUE while receiver p is running
  closed,      \* closed[p]: p started and was not opened yet
  floor,       \* floor[p]: the lowest version p accepts
  start,       \* start[p]: p's start token, new on every start
  memory,      \* memory[p]: the parts the stateful service holds, as
               \* <<sender, number>> pairs. A restart empties it.

  \* --- each sender, on its disk ---
  delivered,   \* delivered[s]: the highest part an owner answered 200 for
  oldestKept,  \* oldestKept[s]: the oldest part still on disk. Parts from it
               \* up to delivered[s] are the kept parts.
  replayedTo,  \* replayedTo[s] = <<receiver, start token>>: where the sender
               \* last finished a replay

  \* --- each sender, in its memory ---
  view,        \* view[s]: the ring version sender s routes with
  knownStart,  \* knownStart[s][p]: the start token s last read from p's
               \* answers; 0 means none
  aimedAt,     \* aimedAt[s] = <<receiver, start token>>: who the sender is
               \* sending to now
  cursor,      \* cursor[s]: the next part to send to aimedAt[s]

  \* --- the network ---
  calls,       \* data calls sent and not yet handled by a receiver

  \* --- bookkeeping, only for checking the rules ---
  counted,     \* parts some receiver took as new, so added to its totals
  early,       \* TRUE once a receiver took a new part from a sender while it
               \* missed a part that sender still kept
  crashes      \* how many crashes happened so far

vars == <<current, next, up, closed, floor, start, memory, delivered,
          oldestKept, replayedTo, view, knownStart, aimedAt, cursor, calls,
          counted, early, crashes>>

\* Groups of variables, for the lines that say "nothing else changes".
storeVars == <<current, next>>
receiverVars == <<up, closed, floor, start, memory>>
diskVars == <<delivered, oldestKept, replayedTo>>
senderVars == <<view, knownStart, aimedAt, cursor>>
checkVars == <<counted, early>>

Max(x, y) == IF x > y THEN x ELSE y

\* The receiver sender s sends the shard to, and with which start token.
Target(s) == Owner[view[s]]
Wanted(s) == <<Target(s), knownStart[s][Target(s)]>>

(*****************************************************************************)
(* THE FIRST STATE                                                           *)
(*****************************************************************************)

\* Ring 1, both receivers open with an empty memory. Every sender has its
\* parts waiting, knows the start tokens, and has nothing to replay.
Init ==
  /\ current = 1 /\ next = 0
  /\ up = [p \in Receivers |-> TRUE]
  /\ closed = [p \in Receivers |-> FALSE]
  /\ floor = [p \in Receivers |-> 1]
  /\ start = [p \in Receivers |-> 1]
  /\ memory = [p \in Receivers |-> {}]
  /\ delivered = [s \in Senders |-> 0]
  /\ oldestKept = [s \in Senders |-> 1]
  /\ replayedTo = [s \in Senders |-> <<Owner[1], 1>>]
  /\ view = [s \in Senders |-> 1]
  /\ knownStart = [s \in Senders |-> [p \in Receivers |-> 1]]
  /\ aimedAt = [s \in Senders |-> <<Owner[1], 1>>]
  /\ cursor = [s \in Senders |-> 1]
  /\ calls = {}
  /\ counted = {} /\ early = FALSE /\ crashes = 0

(*****************************************************************************)
(* PART 2: ACTIONS                                                           *)
(*****************************************************************************)

(* ------------------------------ senders --------------------------------- *)

\* Sender s reads the store and takes the committed ring.
Switch(s) ==
  /\ view[s] < current
  /\ view' = [view EXCEPT ![s] = current]
  /\ UNCHANGED <<storeVars, receiverVars, diskVars, knownStart, aimedAt,
                 cursor, calls, checkVars, crashes>>

\* Sender s learns receiver p's start token: from its probe call every 2
\* seconds, or from the answer to any call that carried a token. A closed
\* receiver names its token too.
\* (Break "noProbe": only while the sender has a part waiting to go out,
\* as if the token came back on data calls alone.)
Probe(s, p) ==
  /\ up[p] /\ knownStart[s][p] # start[p]
  /\ (Break = "noProbe" => delivered[s] < MaxParts)
  /\ knownStart' = [knownStart EXCEPT ![s][p] = start[p]]
  /\ UNCHANGED <<storeVars, receiverVars, diskVars, view, aimedAt, cursor,
                 calls, checkVars, crashes>>

\* Where sender s saved its last finished replay, after a step that leaves
\* its cursor at c and its delivered count at d while aimed at w: once the
\* cursor is past every part delivered before, the replay to w is finished.
ReplayedAfter(s, w, c, d) == IF c > d THEN w ELSE replayedTo[s]

\* Sender s aims at the owner its ring names, with the start token it knows.
\* WHEN: that is not who it is aimed at now.
\* WHAT: if it finished a replay to exactly that receiver and start, it goes
\*       on with the first part not yet delivered. Otherwise it goes back to
\*       its oldest kept part: a replay.
\* (Break "noReplay" never goes back. Break "resumeBlind" does not go back
\* after the sender's own restart.)
Aim(s) ==
  /\ knownStart[s][Target(s)] # 0
  /\ aimedAt[s] # Wanted(s)
  /\ LET resume == \/ replayedTo[s] = Wanted(s)
                   \/ Break = "noReplay"
                   \/ (Break = "resumeBlind" /\ aimedAt[s] = Nowhere)
         c == IF resume THEN delivered[s] + 1 ELSE oldestKept[s]
     IN /\ cursor' = [cursor EXCEPT ![s] = c]
        /\ replayedTo' = [replayedTo EXCEPT ![s] =
                            ReplayedAfter(s, Wanted(s), c, delivered[s])]
  /\ aimedAt' = [aimedAt EXCEPT ![s] = Wanted(s)]
  /\ UNCHANGED <<storeVars, receiverVars, delivered, oldestKept, view,
                 knownStart, calls, checkVars, crashes>>

\* Sender s sends (or sends again) the part at its cursor.
\* WHEN: it is aimed at the owner its ring names, with the token it knows.
\* WHAT: a data call goes on the wire, with the ring version, the start
\*       token, and the replay mark when the part was delivered before.
Send(s) ==
  /\ aimedAt[s] = Wanted(s)
  /\ cursor[s] <= MaxParts
  /\ LET c == [s |-> s, n |-> cursor[s], v |-> view[s], d |-> Target(s),
               k |-> knownStart[s][Target(s)],
               replay |-> cursor[s] <= delivered[s]]
     IN /\ c \notin calls
        /\ calls' = calls \cup {c}
  /\ UNCHANGED <<storeVars, receiverVars, diskVars, senderVars,
                 checkVars, crashes>>

\* Sender s deletes its oldest kept part: its retention ran out.
\* WHEN: the part was delivered. A part not yet delivered is never deleted.
\* WHAT: a replay under way skips the deleted part.
Expire(s) ==
  /\ Expires /\ oldestKept[s] <= delivered[s]
  /\ LET c == Max(cursor[s], oldestKept[s] + 1) IN
     /\ oldestKept' = [oldestKept EXCEPT ![s] = @ + 1]
     /\ cursor' = [cursor EXCEPT ![s] = c]
     /\ replayedTo' = [replayedTo EXCEPT ![s] =
                         IF aimedAt[s] = Nowhere THEN @
                         ELSE ReplayedAfter(s, aimedAt[s], c, delivered[s])]
  /\ UNCHANGED <<storeVars, receiverVars, delivered, view, knownStart,
                 aimedAt, calls, checkVars, crashes>>

\* Sender s crashes and starts again, in one step: a sender that is down
\* does nothing, which every other order of steps already covers.
\* WHAT: its memory is gone: who it was aimed at and the start tokens it
\*       knew. Its disk stays: the parts, how far they were delivered, and
\*       where it last finished a replay. It reads the ring afresh later.
SenderRestart(s) ==
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ aimedAt' = [aimedAt EXCEPT ![s] = Nowhere]
  /\ knownStart' = [knownStart EXCEPT ![s] = [p \in Receivers |-> 0]]
  /\ UNCHANGED <<storeVars, receiverVars, diskVars, view, cursor, calls,
                  checkVars>>

(* ----------------------------- receivers -------------------------------- *)

\* The ring guard refuses a data call: closed, below the floor, or carrying
\* a start token that is not its own. (Break "noToken" skips the last.)
Refused(c) ==
  \/ closed[c.d]
  \/ c.v < floor[c.d]
  \/ (Break # "noToken" /\ c.k # start[c.d])

\* A data call c arrives at its receiver.
\* WHAT: refused, the call is gone and the sender still has the part.
\*       Taken, the floor rises and the stateful service holds the part. A
\*       part without the replay mark is counted.
\* The 200 reaches the sender in this same step, or never (answered is
\* FALSE: a lost answer). The sender uses it only while it is still aimed
\* at this receiver and start and its cursor is on this part; then the
\* cursor moves on and the part counts as delivered. Any other answer is
\* dropped, as it belongs to a call the sender gave up on. So a late
\* answer is the same as a lost one, or as one in time followed by the
\* sender's own later steps. (Answers as their own step made the safety
\* check grow past 25 million states.)
\* The bookkeeping notes when a new part is taken while the receiver misses
\* an earlier part its sender still keeps.
Handle(c, answered) ==
  /\ c \in calls /\ up[c.d]
  /\ calls' = calls \ {c}
  /\ IF Refused(c)
     THEN /\ ~answered
          /\ UNCHANGED <<floor, memory, counted, early, cursor, delivered,
                         replayedTo>>
     ELSE /\ floor' = [floor EXCEPT ![c.d] = Max(@, c.v)]
          /\ memory' = [memory EXCEPT ![c.d] = @ \cup {<<c.s, c.n>>}]
          /\ counted' = IF c.replay THEN counted ELSE counted \cup {<<c.s, c.n>>}
          /\ early' = (early \/ (~c.replay /\
                         \E n \in oldestKept[c.s]..(c.n - 1) :
                           <<c.s, n>> \notin memory[c.d]))
          /\ IF answered /\ <<c.d, c.k>> = aimedAt[c.s] /\ c.n = cursor[c.s]
             THEN LET d == Max(delivered[c.s], c.n) IN
                  /\ cursor' = [cursor EXCEPT ![c.s] = c.n + 1]
                  /\ delivered' = [delivered EXCEPT ![c.s] = d]
                  /\ replayedTo' = [replayedTo EXCEPT ![c.s] =
                                      ReplayedAfter(c.s, aimedAt[c.s], c.n + 1, d)]
             ELSE UNCHANGED <<cursor, delivered, replayedTo>>
  /\ UNCHANGED <<storeVars, up, closed, start, oldestKept, view, knownStart,
                 aimedAt, crashes>>

\* Receiver p crashes.
Crash(p) ==
  /\ up[p] /\ crashes < MaxCrashes
  /\ up' = [up EXCEPT ![p] = FALSE]
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<storeVars, closed, floor, start, memory, diskVars,
                 senderVars, calls, checkVars>>

\* Receiver p starts again: closed, floor 0, a new start token, and an empty
\* memory.
Restart(p) ==
  /\ ~up[p]
  /\ up' = [up EXCEPT ![p] = TRUE]
  /\ closed' = [closed EXCEPT ![p] = TRUE]
  /\ floor' = [floor EXCEPT ![p] = 0]
  /\ start' = [start EXCEPT ![p] = @ + 1]
  /\ memory' = [memory EXCEPT ![p] = {}]
  /\ UNCHANGED <<storeVars, diskVars, senderVars, calls, checkVars,
                 crashes>>

(* ------------------------------ proposer -------------------------------- *)

\* The proposer starts a ring change.
Propose ==
  /\ next = 0 /\ current < MaxVer
  /\ next' = current + 1
  /\ UNCHANGED <<current, receiverVars, diskVars, senderVars, calls,
                 checkVars, crashes>>

\* A fence call reaches receiver p of the ring in use: it raises its floor
\* to the pending version. A closed receiver does too, and stays closed.
Fence(p) ==
  /\ next # 0 /\ p \in Members[current] /\ up[p] /\ floor[p] < next
  /\ floor' = [floor EXCEPT ![p] = next]
  /\ UNCHANGED <<storeVars, up, closed, start, memory, diskVars, senderVars,
                 calls, checkVars, crashes>>

\* The proposer commits: every receiver of the ring in use is fenced, or
\* down.
Commit ==
  /\ next # 0
  /\ \A p \in Members[current] : ~up[p] \/ floor[p] >= next
  /\ current' = next /\ next' = 0
  /\ UNCHANGED <<receiverVars, diskVars, senderVars, calls,
                 checkVars, crashes>>

\* The proposer opens a started receiver, with its start token, at the
\* pending version or else the committed one.
Open(p) ==
  /\ up[p] /\ closed[p]
  /\ closed' = [closed EXCEPT ![p] = FALSE]
  /\ floor' = [floor EXCEPT ![p] = Max(@, IF next # 0 THEN next ELSE current)]
  /\ UNCHANGED <<storeVars, up, start, memory, diskVars, senderVars, calls,
                  checkVars, crashes>>

(* ------------------- every step the world can take ---------------------- *)

Next ==
  \/ \E s \in Senders : Switch(s) \/ Aim(s) \/ Send(s) \/ Expire(s)
                        \/ SenderRestart(s)
  \/ \E s \in Senders, p \in Receivers : Probe(s, p)
  \/ \E c \in calls, answered \in BOOLEAN : Handle(c, answered)
  \/ \E p \in Receivers : Crash(p) \/ Restart(p) \/ Fence(p) \/ Open(p)
  \/ Propose \/ Commit


\* Fairness: a step that stays possible is taken at some point. Only used
\* for the "in the end" rules. Crashes and deleting kept parts are left out:
\* nothing is forced to crash, and no part is forced to run out.
Fairness ==
  /\ \A s \in Senders : WF_vars(Switch(s)) /\ WF_vars(Aim(s)) /\ WF_vars(Send(s))
  /\ \A s \in Senders, p \in Receivers : WF_vars(Probe(s, p))
  \* A sender that sends its part again and again gets it taken, with the
  \* answer, in the end, even if many answers get lost first. One rule per
  \* sender, not per call: a rule per call made the formula too large for
  \* the checker.
  /\ \A s \in Senders :
       SF_vars(\E c \in calls : /\ c.s = s /\ <<c.d, c.k>> = aimedAt[s]
                                /\ c.n = cursor[s] /\ Handle(c, TRUE))
  \* A call on the wire to a running receiver leaves the wire in the end,
  \* so a refused one does not stop its sender from sending again.
  /\ WF_vars(\E c \in calls : Handle(c, FALSE))
  /\ \A p \in Receivers : WF_vars(Restart(p)) /\ WF_vars(Fence(p)) /\ WF_vars(Open(p))
  /\ WF_vars(Propose) /\ WF_vars(Commit)

Spec == Init /\ [][Next]_vars /\ Fairness

\* The two senders are interchangeable. Safety checks only.
SenderSymmetry == Permutations(Senders)

(*****************************************************************************)
(* PART 3: THE RULES                                                         *)
(*****************************************************************************)

\* Rule 1, in EVERY state: replay before new. No receiver takes a new part
\* from a sender while it misses an earlier part that sender still keeps.
ReplayBeforeNew == ~early

\* Rule 2, in EVERY state: the replay mark is true. A call marked as a
\* replay carries a part some receiver already took as new. Otherwise a
\* part would never be counted at all.
OnlyCountedPartsAreReplayed ==
  \A c \in calls : c.replay => <<c.s, c.n>> \in counted

\* Rule 3, about the END of every run: every part is delivered.
AllDelivered == <>[](\A s \in Senders : delivered[s] = MaxParts)

\* Rule 4, about the END of every run: rebuilt in the end. The owner of the
\* last ring runs, is open, and holds every part the senders still keep,
\* also from a sender with nothing new to send.
RebuiltInTheEnd ==
  <>[](LET o == Owner[current] IN
       /\ up[o] /\ ~closed[o]
       /\ \A s \in Senders : \A n \in oldestKept[s]..delivered[s] :
            <<s, n>> \in memory[o])
===============================================================================
