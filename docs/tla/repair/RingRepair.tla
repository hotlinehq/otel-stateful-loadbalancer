------------------------------ MODULE RingRepair ------------------------------
(*****************************************************************************)
(* A model of the store going back (a lost write) and the proposer repairing *)
(* the ring on its own by jumping above the receivers' floors ("option C").  *)
(*                                                                           *)
(* It is RingSwitch.tla with three changes, kept apart so the full checks    *)
(* of RingSwitch.tla stay as they are:                                       *)
(*                                                                           *)
(*   1. A ring is no longer fixed per version. The store holds the version   *)
(*      AND the receivers, and a lost write can make the same version come   *)
(*      back with other receivers. Senders keep the ring they read.          *)
(*   2. LoseWrite: the store goes back to any state it held before,          *)
(*      including empty. This is any store that can lose a confirmed write   *)
(*      (Redis on failover, a database restored from a backup), not only     *)
(*      Redis.                                                               *)
(*   3. Service discovery is a variable: the receivers the proposer wants.   *)
(*      A receiver can leave it while it still runs (a scale-down: it is no  *)
(*      longer wanted, but its pod still answers until it stops).            *)
(*                                                                           *)
(* To stay small, a fence call and the open call of a started receiver are   *)
(* one step each (in RingSwitch.tla they wait on the network). That is safe  *)
(* here because those orders are checked there; this model looks only at    *)
(* what the store going back adds.                                           *)
(*                                                                           *)
(* Notation is explained at the top of RingSwitch.tla.                       *)
(*                                                                           *)
(* WORDS                                                                     *)
(*   floor     the lowest version a receiver still accepts.                  *)
(*   fence     a call from the proposer that raises a receiver's floor.      *)
(*   proposer  the sender that writes ring changes.                          *)
(*   jump      option C's second kind of write: when a receiver's floor is   *)
(*             above everything in the store, write a fresh ring at the      *)
(*             highest floor + 1, fence, then commit.                        *)
(*****************************************************************************)

EXTENDS Naturals, FiniteSets, TLC

\* Values given in the .cfg file:
\*   Repair     how the proposer reacts when it sees a floor above the store:
\*                "none"   it does not look at floors at all (no repair; the
\*                         ring just goes on from the store's version)
\*                "jump"   option C as written: jump above the highest
\*                         floor, fencing the receivers it knows (the wanted
\*                         ones and those in the rings the store holds)
\*                "jumpAll" option C, fencing every receiver that service
\*                         discovery does not report gone, wanted or not
\*   FloorCheck TRUE: every fence reply also says the floor the receiver had
\*              before, and a jump commits only if all of them were below its
\*              version; otherwise it jumps again, higher. FALSE: the jump
\*              trusts the floors the proposer heard before it wrote.
\*   DiskFloor  TRUE: a receiver keeps its floor on disk across a restart (it
\*              still starts closed). FALSE: it starts with floor 0.
\*   WaitDown   TRUE: a commit waits for a receiver that is down until it is
\*              back and confirmed (store decision 22: down only blocks; a
\*              receiver leaves only when service discovery says it is gone,
\*              which this model never does). FALSE: a down receiver is
\*              skipped, as RingSwitch.tla models it.
\*   FenceNew   TRUE: a usual change also fences the receivers of the new
\*              ring before it commits, so they remember its version too.
\*   Break      "none", or "oldAcks" (see NewAcks).
\*   MaxCrashes how many receiver crashes one run may have.
\*   MaxLoss    how many times one run may lose writes.
\*   MaxVer     the highest version a run may write (keeps it finite).
\*   Proposers  the pods that may act as proposer.
CONSTANTS Repair, FloorCheck, DiskFloor, WaitDown, FenceNew, Break, MaxCrashes, MaxLoss, MaxVer, Proposers

T1 == {"ta", "tb"}                 \* two senders
T2 == {"c1", "c2", "c3"}           \* three receivers; c3 is the one scaled
Calls == {"a", "b"}
Home == [a |-> "ta", b |-> "tb"]   \* calls on different senders, on purpose

\* The owner of the one route (r1) in a ring with receivers S. It stands in
\* for the hash ring: the route moves to c3 while c3 is in the ring.
Owner(S) == IF "c3" \in S THEN "c3" ELSE "c1"

\* A ring as the store and the senders hold it: a version and its receivers.
\* Version 0 with no receivers is the empty store.
Ring(v, S) == [v |-> v, S |-> S]
NoRing == Ring(0, {})

\* A pending ring also says whether it is a jump, because a jump fences more.
Pending(v, S, j) == [v |-> v, S |-> S, j |-> j]
NoPending == Pending(0, {}, FALSE)

Max(x, y) == IF x > y THEN x ELSE y

VARIABLES
  \* --- the store ---
  cur,       \* the committed ring
  nxt,       \* the pending ring (NoPending: none)
  hist,      \* every <<cur, nxt>> the store ever held: a lost write goes
            \* back to one of them
  losses,    \* how many times writes were lost so far
  \* --- service discovery ---
  wanted,    \* the receivers service discovery lists now
  dchanges,  \* how many times it changed so far
  \* --- receivers ---
  up, floor, closed,
  \* --- senders ---
  view,      \* view[t]: the ring sender t routes with
  queue,     \* queue[t]: calls on sender t's disk
  \* --- proposers ---
  seen,      \* seen[q] = <<cur, nxt>> as proposer q last read the store
  acks,      \* acks[q][p]: highest version receiver p confirmed to q
  pf,        \* pf[q]: the highest floor proposer q has heard from a receiver
  \* --- network ---
  msgs, replies,
  \* --- bookkeeping for the rules ---
  saved, accVer, accPod, twoWriters, crashes

vars == <<cur, nxt, hist, losses, wanted, dchanges, up, floor, closed, view,
          queue, seen, acks, pf, msgs, replies, saved, accVer, accPod,
          twoWriters, crashes>>

Init ==
  /\ cur = Ring(1, {"c1", "c2"}) /\ nxt = NoPending
  \* The empty store is in the history: a loss may go all the way back.
  /\ hist = {<<NoRing, NoPending>>, <<Ring(1, {"c1", "c2"}), NoPending>>}
  /\ losses = 0
  /\ wanted = {"c1", "c2"} /\ dchanges = 0
  /\ up = [p \in T2 |-> TRUE]
  /\ floor = [p \in T2 |-> 1]
  /\ closed = [p \in T2 |-> FALSE]
  /\ view = [t \in T1 |-> Ring(1, {"c1", "c2"})]
  /\ queue = [t \in T1 |-> {c \in Calls : Home[c] = t}]
  /\ seen = [q \in Proposers |-> <<Ring(1, {"c1", "c2"}), NoPending>>]
  /\ acks = [q \in Proposers |-> [p \in T2 |-> 0]]
  /\ pf = [q \in Proposers |-> 0]
  /\ msgs = {} /\ replies = {} /\ saved = {}
  /\ accVer = 0 /\ accPod = "none" /\ twoWriters = FALSE /\ crashes = 0

\* A write to the store: it becomes <<c, n>> and is added to the history.
Write(c, n) ==
  /\ cur' = c /\ nxt' = n
  /\ hist' = hist \cup {<<c, n>>}

(* ------------------------------ the store ------------------------------- *)

\* The store loses its latest writes: it goes back to a state it held before.
\* Senders, receivers and proposers keep what they already read or did.
LoseWrite ==
  /\ losses < MaxLoss
  /\ \E h \in hist :
       /\ h # <<cur, nxt>>
       /\ cur' = h[1] /\ nxt' = h[2]
  /\ losses' = losses + 1
  /\ UNCHANGED <<hist, wanted, dchanges, up, floor, closed, view, queue, seen,
                 acks, pf, msgs, replies, saved, accVer, accPod, twoWriters,
                 crashes>>

(* -------------------------- service discovery --------------------------- *)

\* c3 is scaled up (becomes wanted) or down (no longer wanted). Scaled down,
\* it still runs and answers until it crashes: being unwanted is not gone.
ScaleUp ==
  /\ dchanges < 2 /\ "c3" \notin wanted
  /\ wanted' = wanted \cup {"c3"} /\ dchanges' = dchanges + 1
  /\ UNCHANGED <<cur, nxt, hist, losses, up, floor, closed, view, queue, seen,
                 acks, pf, msgs, replies, saved, accVer, accPod, twoWriters,
                 crashes>>

ScaleDown ==
  /\ dchanges < 2 /\ "c3" \in wanted
  /\ wanted' = wanted \ {"c3"} /\ dchanges' = dchanges + 1
  /\ UNCHANGED <<cur, nxt, hist, losses, up, floor, closed, view, queue, seen,
                 acks, pf, msgs, replies, saved, accVer, accPod, twoWriters,
                 crashes>>

(* ------------------------------ senders --------------------------------- *)

Send(t, c) ==
  /\ c \in queue[t]
  /\ LET m == [t |-> t, c |-> c, v |-> view[t].v, d |-> Owner(view[t].S)]
     IN /\ m \notin msgs
        /\ msgs' = msgs \cup {m}
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, up, floor, closed,
                 view, queue, seen, acks, pf, replies, saved, accVer, accPod,
                 twoWriters, crashes>>

\* A sender takes the committed ring when it is newer than its own. A sender
\* never goes down: if the store went back, it keeps its ring.
Switch(t) ==
  /\ view[t].v < cur.v
  /\ view' = [view EXCEPT ![t] = cur]
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, up, floor, closed,
                 queue, seen, acks, pf, msgs, replies, saved, accVer, accPod,
                 twoWriters, crashes>>

GotReply(rep) ==
  /\ rep \in replies
  /\ replies' = replies \ {rep}
  /\ queue' = [queue EXCEPT ![rep.t] = @ \ {rep.c}]
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, up, floor, closed,
                 view, seen, acks, pf, msgs, saved, accVer, accPod,
                 twoWriters, crashes>>

(* ----------------------------- receivers -------------------------------- *)

\* As in RingSwitch.tla: refuse when closed or below the floor; otherwise
\* raise the floor, save, reply. Two writers: this receiver accepts the route
\* after another receiver accepted it at the same or a newer version.
Handle(m) ==
  /\ m \in msgs /\ up[m.d]
  /\ msgs' = msgs \ {m}
  /\ IF closed[m.d] \/ m.v < floor[m.d]
     THEN UNCHANGED <<floor, saved, replies, accVer, accPod, twoWriters>>
     ELSE /\ floor' = [floor EXCEPT ![m.d] = Max(@, m.v)]
          /\ saved' = saved \cup {m.c}
          /\ replies' = replies \cup {[t |-> m.t, c |-> m.c]}
          /\ twoWriters' = (twoWriters \/ (accVer >= m.v /\ accPod # m.d))
          /\ IF m.v >= accVer
             THEN accVer' = m.v /\ accPod' = m.d
             ELSE UNCHANGED <<accVer, accPod>>
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, up, closed, view,
                 queue, seen, acks, pf, crashes>>

Crash(p) ==
  /\ up[p] /\ crashes < MaxCrashes
  /\ up' = [up EXCEPT ![p] = FALSE] /\ crashes' = crashes + 1
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, floor, closed, view,
                 queue, seen, acks, pf, msgs, replies, saved, accVer, accPod,
                 twoWriters>>

\* A receiver starts again closed and waits to be opened; its floor is 0
\* unless DiskFloor.
Restart(p) ==
  /\ ~up[p]
  /\ up' = [up EXCEPT ![p] = TRUE]
  /\ floor' = [floor EXCEPT ![p] = IF DiskFloor THEN @ ELSE 0]
  /\ closed' = [closed EXCEPT ![p] = TRUE]
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, view, queue, seen,
                 acks, pf, msgs, replies, saved, accVer, accPod, twoWriters,
                 crashes>>

(* ------------------------------ proposer -------------------------------- *)

CanWrite(q) == <<cur, nxt>> = seen[q]   \* compare-and-swap on the whole state

\* The highest version in what q read.
Top(q) == Max(seen[q][1].v, seen[q][2].v)

\* Proposer q must jump: it heard a floor above everything it read (the store
\* went back), or, with FloorCheck, a fence reply of its pending jump showed a
\* floor at or above the jump's version.
Behind(q) ==
  /\ Repair # "none"
  /\ \/ pf[q] > Top(q)
     \/ FloorCheck /\ seen[q][2].j /\ pf[q] >= seen[q][2].v

\* The receivers q knows: the wanted ones and those in the rings it read.
Known(q) == wanted \cup seen[q][1].S \cup seen[q][2].S

ReadStore(q) ==
  /\ seen[q] # <<cur, nxt>>
  /\ seen' = [seen EXCEPT ![q] = <<cur, nxt>>]
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, up, floor, closed,
                 view, queue, acks, pf, msgs, replies, saved, accVer, accPod,
                 twoWriters, crashes>>

\* Proposer q hears receiver p's floor (a reply header on its regular call).
Probe(q, p) ==
  /\ Repair # "none"
  /\ p \in Known(q) /\ up[p] /\ floor[p] > pf[q]
  /\ pf' = [pf EXCEPT ![q] = floor[p]]
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, up, floor, closed,
                 view, queue, seen, acks, msgs, replies, saved, accVer, accPod,
                 twoWriters, crashes>>

\* A new pending ring starts with no confirmations. Once a lost write can
\* bring a version number back with other receivers, a confirmation counts
\* only for the pending ring it was sent for, never for "version N" in
\* general. Break "oldAcks" keeps the confirmations of an earlier ring with
\* the same number.
NewAcks(q) == IF Break = "oldAcks" THEN acks
              ELSE [acks EXCEPT ![q] = [p \in T2 |-> 0]]

\* The usual change: version + 1, with the wanted receivers.
Propose(q) ==
  /\ seen[q][2] = NoPending /\ ~Behind(q)
  /\ wanted # seen[q][1].S /\ seen[q][1].v < MaxVer
  /\ CanWrite(q)
  /\ LET n == Pending(seen[q][1].v + 1, wanted, FALSE)
     IN /\ Write(seen[q][1], n)
        /\ seen' = [seen EXCEPT ![q] = <<seen[q][1], n>>]
  /\ acks' = NewAcks(q)
  /\ UNCHANGED <<losses, wanted, dchanges, up, floor, closed, view, queue,
                 pf, msgs, replies, saved, accVer, accPod, twoWriters,
                 crashes>>

\* Option C's second kind of write: the store went back, so write a fresh
\* ring at the highest floor heard + 1, with the wanted receivers. It
\* replaces whatever was pending.
Jump(q) ==
  /\ Behind(q) /\ pf[q] < MaxVer
  /\ CanWrite(q)
  /\ LET n == Pending(pf[q] + 1, wanted, TRUE)
     IN /\ Write(seen[q][1], n)
        /\ seen' = [seen EXCEPT ![q] = <<seen[q][1], n>>]
  /\ acks' = NewAcks(q)
  /\ UNCHANGED <<losses, wanted, dchanges, up, floor, closed, view, queue,
                 pf, msgs, replies, saved, accVer, accPod, twoWriters,
                 crashes>>

\* The receivers a pending ring must fence before it commits.
\*   usual change: the receivers of the committed ring it read.
\*   jump, "jump": every receiver q knows.
\*   jump, "jumpAll": every receiver service discovery does not report
\*                   gone. In the model a running receiver is never gone.
FenceSet(q) ==
  IF ~seen[q][2].j
  THEN seen[q][1].S \cup (IF FenceNew THEN seen[q][2].S ELSE {})
  ELSE IF Repair = "jumpAll" THEN {p \in T2 : up[p]} \cup Known(q)
  ELSE Known(q)

\* A fence call, answered in the same step.
Fence(q, p) ==
  /\ seen[q][2] # NoPending
  /\ p \in FenceSet(q) /\ up[p] /\ acks[q][p] < seen[q][2].v
  /\ floor' = [floor EXCEPT ![p] = Max(@, seen[q][2].v)]
  /\ acks' = [acks EXCEPT ![q][p] = seen[q][2].v]
  /\ pf' = IF FloorCheck THEN [pf EXCEPT ![q] = Max(@, floor[p])] ELSE pf
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, up, closed, view,
                 queue, seen, msgs, replies, saved, accVer, accPod,
                 twoWriters, crashes>>

\* Open a started receiver of the ring in use or the pending one, at the
\* pending version (or the committed one), from a fresh read of the store.
Open(q, p) ==
  /\ up[p] /\ closed[p] /\ seen[q] = <<cur, nxt>>
  /\ p \in seen[q][1].S \cup seen[q][2].S
  /\ LET v == Top(q) IN
     /\ v > 0
     /\ floor' = [floor EXCEPT ![p] = Max(@, v)]
     /\ acks' = [acks EXCEPT ![q][p] = Max(@, v)]
  /\ closed' = [closed EXCEPT ![p] = FALSE]
  /\ UNCHANGED <<cur, nxt, hist, losses, wanted, dchanges, up, view, queue,
                 seen, pf, msgs, replies, saved, accVer, accPod, twoWriters,
                 crashes>>

\* Commit the pending ring once every receiver it must fence confirmed, or
\* is down. Not when q has heard a floor above it: then it must jump.
Commit(q) ==
  /\ seen[q][2] # NoPending /\ ~Behind(q)
  /\ CanWrite(q)
  /\ \A p \in FenceSet(q) : acks[q][p] >= seen[q][2].v \/ (~up[p] /\ ~WaitDown)
  /\ LET c == Ring(seen[q][2].v, seen[q][2].S)
     IN /\ Write(c, NoPending)
        /\ seen' = [seen EXCEPT ![q] = <<c, NoPending>>]
  /\ UNCHANGED <<losses, wanted, dchanges, up, floor, closed, view, queue,
                 acks, pf, msgs, replies, saved, accVer, accPod, twoWriters,
                 crashes>>

Next ==
  \/ LoseWrite \/ ScaleUp \/ ScaleDown
  \/ \E t \in T1, c \in Calls : Send(t, c)
  \/ \E t \in T1 : Switch(t)
  \/ \E rep \in replies : GotReply(rep)
  \/ \E m \in msgs : Handle(m)
  \/ \E p \in T2 : Crash(p) \/ Restart(p)
  \/ \E q \in Proposers : ReadStore(q) \/ Propose(q) \/ Jump(q) \/ Commit(q)
  \/ \E q \in Proposers, p \in T2 : Probe(q, p) \/ Fence(q, p) \/ Open(q, p)

Spec == Init /\ [][Next]_vars

ProposerSymmetry == Permutations(Proposers)

(* -------------------------------- rules --------------------------------- *)

\* Never two owners for the route.
OneWriter == ~twoWriters

\* Every call is on its sender's disk or saved by a receiver.
NothingLost == \A c \in Calls : c \in saved \/ c \in queue[Home[c]]
===============================================================================
