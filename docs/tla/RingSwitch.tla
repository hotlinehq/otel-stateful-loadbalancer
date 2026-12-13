------------------------------ MODULE RingSwitch ------------------------------
(*****************************************************************************)
(* A small model of the algorithm in docs/spec.md, for the TLC checker.      *)
(*                                                                           *)
(* HOW TO READ THIS FILE IF YOU DO NOT KNOW TLA+                             *)
(*                                                                           *)
(* The file describes a tiny world: a few senders, a few receivers, a few    *)
(* calls. It has three parts:                                                *)
(*                                                                           *)
(*   1. VARIABLES: everything that can change. One assignment of values to   *)
(*      all variables is called a "state".                                   *)
(*   2. ACTIONS: the steps that can happen, such as "a sender sends a call"  *)
(*      or "a receiver crashes". Each action says when it may happen and     *)
(*      what the variables look like afterwards.                             *)
(*   3. RULES: statements that must be true in every state, such as "never   *)
(*      two writers".                                                        *)
(*                                                                           *)
(* The checker starts from the first state and tries every action that may   *)
(* happen, in every possible order, until it has seen every reachable state. *)
(* If a rule is false in any state, it prints the steps that led there.      *)
(*                                                                           *)
(* NOTATION, the little that is needed:                                      *)
(*                                                                           *)
(*   x' = ...          the value of x AFTER the step. Plain x is the value   *)
(*                     before the step.                                      *)
(*   /\                "and". A list of lines starting with /\ must all hold.*)
(*   \/                "or".                                                 *)
(*   ~                 "not".                                                *)
(*   #                 "is not equal to".                                    *)
(*   \in  \notin       "is a member of" / "is not a member of" a set.        *)
(*   \cup              union of two sets (add members).                      *)
(*   S \ T             the set S without the members of T.                   *)
(*   \A x \in S : P    "for all x in S, P holds".                            *)
(*   \E x \in S : P    "there is some x in S for which P holds".             *)
(*   f[x]              the value that table f holds for x.                   *)
(*   [f EXCEPT ![x] = v]   table f with only the entry for x changed to v.   *)
(*                         Inside it, @ means "the old entry".               *)
(*   [a |-> 1, b |-> 2]    a record (or table) with fields a and b.          *)
(*   UNCHANGED <<x, y>>    x and y keep their values in this step.           *)
(*   A == ...          "A is defined as ...".                                *)
(*                                                                           *)
(* An action is a list of conditions. Lines without a ' say WHEN the step    *)
(* may happen. Lines with a ' say WHAT changes.                              *)
(*                                                                           *)
(* NAMES                                                                     *)
(*                                                                           *)
(*   T1 = the senders   (Collector pods; "tier 1").                          *)
(*   T2 = the receivers (the stateful service; "tier 2").                    *)
(*   The spec's "routing key" is called a "route" here.                      *)
(*                                                                           *)
(* TWO MODES                                                                 *)
(*                                                                           *)
(*   Mode "fence" is the algorithm of the spec: receivers fence and          *)
(*   acknowledge before a new ring is committed.                             *)
(*   Mode "vote" is the earlier draft that failed: senders vote "paused",    *)
(*   and receivers learn the version only from request headers. It is kept   *)
(*   to show that the checker finds its bug.                                 *)
(*                                                                           *)
(* FROZEN AND SLOW PODS, LOST REPLIES                                        *)
(*                                                                           *)
(*   These need no action of their own. A pod that takes no step for a long  *)
(*   time is a frozen pod, and the checker tries every such ordering. A      *)
(*   reply that is never picked up is a lost reply.                          *)
(*****************************************************************************)

\* Bring in whole numbers (+, <, 1..3), set sizes, and Permutations (TLC).
EXTENDS Naturals, FiniteSets, TLC

\* Values given from outside, in the .cfg file next to this one:
\*   Mode       = "fence" or "vote" (see above).
\*   MaxCrashes = how many receiver crashes the checker may try in one run.
\*                A limit keeps the number of states finite.
\*   Break      = "none" for the real algorithm. Any other value breaks ONE
\*                rule of the spec on purpose, to show that the rule is
\*                needed: the checker must then find two writers.
\*                  "ackFirst"     a receiver answers a fence call without
\*                                 raising its floor
\*                  "blindRestart" a receiver restarts open, floor 0
\*                  "diskFloor"    a receiver restarts open, with the floor
\*                                 it had before (kept on disk)
\*                  "closedStart"  a started receiver opens on a fence call
\*                                 with any start token, even an old one
\*                  "mixedHeader"  a sender puts the newest version number on a
\*                                 request it routed with an older ring
\*                  "falseGone"    the commit does not wait for receivers: the
\*                                 adapter wrongly reports live ones as gone
\*                  "blindWrite"   a proposer writes the store without checking
\*                                 that the versions it read are still there
\*   Proposers  = the pods that may act as proposer, as a set of names. One is
\*                enough for most checks; two show what compare-and-swap is for.
\*   FloorFile  = TRUE: each receiver keeps its floor in a file, so a restart
\*                keeps it; it still starts closed and opens only with its
\*                new start token. Needed only with a store that can lose a
\*                confirmed write (repair/README.md, rule 4). FALSE: a
\*                restart starts at floor 0. Not the same as Break
\*                "diskFloor", where the kept floor replaces the closed start.
\*   FenceAll   = TRUE: a proposer may send any receiver a fence call at any
\*                time, at the version it read (the pending one, else the
\*                committed one), answered or not. That is what the code
\*                does: it fences every receiver it knows every 2 seconds,
\*                which is also how it learns which are up (store decision
\*                13). The trace check (trace/README.md) needs it. FALSE:
\*                only the fence calls a change needs, as described below.
\*   ta, tb, a, b = the names of the two senders and their two calls, given
\*                as plain names (ta = ta) so the checker may swap them (see
\*                ProposerAndSenderSymmetry).
CONSTANTS Mode, MaxCrashes, Break, FloorFile, FenceAll, Proposers, ta, tb, a, b

(*****************************************************************************)
(* THE TINY WORLD                                                            *)
(*****************************************************************************)

T1 == {ta, tb}                           \* two senders
T2 == {"c1", "c3"}                       \* two receivers

\* Two calls, both on route r1, the route that moves. (A call on a route
\* that never moves can never have two writers; it only made the model
\* hours longer.)
Calls == {a, b}
RouteOf == [c \in Calls |-> "r1"]

\* Which sender received each call from a client. Calls a and b are on
\* different senders on purpose: the dangerous case is two senders that
\* disagree about the ring for the same route.
Home == (a :> ta) @@ (b :> tb)

\* The ring goes through three versions: 1, then 2, then 3.
MaxVer == 3

\* Which receivers are in the ring at each version.
\*   version 1: c1
\*   version 2: c1 and c3   (scale up)
\*   version 3: c1          (scale down again)
\* A receiver that owns no route can never be one of two writers, so the
\* model has none: a third receiver that only took fence calls and crashed
\* made the checks several times longer.
Members == <<{"c1"}, {"c1", "c3"}, {"c1"}>>

\* Who owns each route at each version. This stands in for the hash ring.
\* Route r1 moves from c1 to c3 and back to c1.
Owner == << [r1 |-> "c1"], [r1 |-> "c3"], [r1 |-> "c1"] >>

(*****************************************************************************)
(* PART 1: VARIABLES (everything that can change)                            *)
(*****************************************************************************)

VARIABLES
  \* --- the store (in Kubernetes: a ConfigMap and Leases) ---
  current,   \* the committed ring version; senders may route with it
  next,      \* a proposed version that is not committed yet; 0 means none
  acks,      \* acks[q][p]: the highest version receiver p answered proposer
            \* q's fence call for; 0 means none. Kept by the proposer.
  voted,     \* senders that wrote "I am paused" (only used in mode "vote")

  \* --- each receiver ---
  up,        \* up[p] is TRUE while receiver p is running
  floor,     \* floor[p] is the lowest version receiver p accepts
  closed,    \* closed[p]: receiver p started and was not opened yet; it
            \* refuses every versioned request and reports "not ready"
  inc,       \* inc[p]: receiver p's start token, new on every start. The model
            \* counts starts; the real receiver picks a random value.

  \* --- each sender ---
  view,      \* view[t] is the ring version sender t routes with right now
  queue,     \* queue[t] is the set of calls on sender t's disk

  \* --- each proposer ---
  seen,      \* seen[q] = <<current, next>> as proposer q last read them from
            \* the store. It may be out of date: another proposer may have
            \* written since.
  tok,       \* tok[q][p]: the start token proposer q last got from receiver p

  \* --- the network ---
  msgs,      \* requests sent and not yet handled by a receiver
  fmsgs,     \* fence calls: an empty request with the version header, and
            \* to open a started receiver also its start token (t; 0 = none),
            \* from a proposer to a receiver, not yet handled
  replies,   \* "200 OK" replies sent and not yet picked up by a sender

  \* --- bookkeeping, only for checking the rules ---
  saved,     \* calls that some receiver saved (this survives crashes)
  accVer,    \* accVer[r]: the highest version under which route r was accepted
  accPod,    \* accPod[r]: the receiver that accepted route r under accVer[r]
  twoWriters,\* becomes TRUE the moment the one-writer rule is broken
  crashes    \* how many crashes happened so far

\* All variables in one list, for the lines that say "nothing else changes".
vars == <<current, next, acks, voted, up, floor, view, queue, msgs, replies,
          saved, accVer, accPod, twoWriters, crashes, seen, fmsgs,
          closed, inc, tok>>

Routes == {"r1"}

\* Every request that could ever exist: sender t sends call c with version v
\* to receiver d. Only needed for the fairness part at the end.
AllMsgs == [t : T1, c : Calls, v : 1..MaxVer, d : T2]

\* The larger of two numbers.
Max(x, y) == IF x > y THEN x ELSE y


(*****************************************************************************)
(* THE FIRST STATE                                                           *)
(*****************************************************************************)

Init ==
  /\ current = 1 /\ next = 0 /\ voted = {}                \* ring 1, no change pending
  /\ acks = [q \in Proposers |-> [p \in T2 |-> 0]]       \* nobody fenced yet
  /\ fmsgs = {}
  /\ closed = [p \in T2 |-> FALSE] /\ inc = [p \in T2 |-> 0]
  /\ tok = [q \in Proposers |-> [p \in T2 |-> 0]]
  /\ up = [p \in T2 |-> TRUE]                             \* all receivers run
  /\ floor = [p \in T2 |-> 1]                             \* and accept version 1 and up
  /\ view = [t \in T1 |-> 1]                              \* all senders use ring 1
  /\ queue = [t \in T1 |-> {c \in Calls : Home[c] = t}]   \* each call waits on its sender
  /\ msgs = {} /\ replies = {} /\ saved = {}              \* nothing sent, nothing saved
  /\ accVer = [r \in Routes |-> 0]
  /\ accPod = [r \in Routes |-> "none"]
  /\ twoWriters = FALSE
  /\ crashes = 0
  /\ seen = [q \in Proposers |-> <<1, 0>>]              \* every proposer read the store

(*****************************************************************************)
(* PART 2: ACTIONS                                                           *)
(*****************************************************************************)

(* ------------------------------ senders --------------------------------- *)

\* Sender t sends (or sends again) call c.
\* WHEN: the call is still on its disk, and the same request is not already
\*       on the wire. In mode "vote" a paused sender does not send.
\* WHAT: a request goes on the wire. It carries the sender's ring version
\*       and goes to the owner that this ring gives for the call's route.
\* Note that the sender uses its own view, which may be out of date. That is
\* how a slow or frozen sender shows up in the model.
Send(t, c) ==
  /\ c \in queue[t]
  /\ (Mode = "vote" => t \notin voted)
  /\ LET m == [t |-> t, c |-> c,
                \* The version on the request is the version of the ring that
                \* picked the owner. (Break "mixedHeader" gets this wrong.)
                v |-> IF Break = "mixedHeader" THEN current ELSE view[t],
                d |-> Owner[view[t]][RouteOf[c]]]
     IN /\ m \notin msgs
        /\ msgs' = msgs \cup {m}
  /\ UNCHANGED <<current, next, acks, voted, up, floor, view, queue, replies,
                 saved, accVer, accPod, twoWriters, crashes, seen, fmsgs, closed, inc, tok>>

\* Sender t reads the store and takes the committed ring.
\* WHEN: its view is older than the committed version.
\* WHAT: its view becomes the committed version (and its vote is cleared).
\* A sender may delay this step for as long as it likes: that is a slow sender.
Switch(t) ==
  /\ view[t] < current
  /\ view' = [view EXCEPT ![t] = current]
  /\ voted' = voted \ {t}
  /\ UNCHANGED <<current, next, acks, up, floor, queue, msgs, replies, saved,
                 accVer, accPod, twoWriters, crashes, seen, fmsgs, closed, inc, tok>>

\* A "200 OK" reply reaches its sender.
\* WHAT: the reply is used up and the call leaves the sender's disk.
\* This is the ONLY action that removes a call from a disk queue.
GotReply(rep) ==
  /\ rep \in replies
  /\ replies' = replies \ {rep}
  /\ queue' = [queue EXCEPT ![rep.t] = @ \ {rep.c}]
  /\ UNCHANGED <<current, next, acks, voted, up, floor, view, msgs, saved,
                 accVer, accPod, twoWriters, crashes, seen, fmsgs, closed, inc, tok>>

\* Only in mode "vote" (the failed draft): sender t pauses and writes its vote.
Vote(t) ==
  /\ Mode = "vote" /\ next # 0 /\ t \notin voted
  /\ voted' = voted \cup {t}
  /\ UNCHANGED <<current, next, acks, up, floor, view, queue, msgs, replies,
                 saved, accVer, accPod, twoWriters, crashes, seen, fmsgs, closed, inc, tok>>

(* ----------------------------- receivers -------------------------------- *)

\* A request m arrives at its receiver m.d.
\* WHEN: the request is on the wire and the receiver is running.
\* WHAT: the request leaves the wire, and then one of two things:
\*   - the receiver is closed, or the version is below its floor: refused
\*     (a 503). Nothing
\*     else changes; the sender still has the call and will send it again.
\*   - otherwise: accepted. The floor rises to the request's version, the
\*     call is saved, and a "200 OK" goes on the wire.
\* The accepted branch also keeps the bookkeeping for the one-writer rule:
\* the rule is broken if this receiver accepts a route that ANOTHER receiver
\* already accepted under the same or a newer version.
Handle(m) ==
  /\ m \in msgs /\ up[m.d]
  /\ msgs' = msgs \ {m}
  /\ IF closed[m.d] \/ m.v < floor[m.d]
     THEN UNCHANGED <<floor, saved, replies, accVer, accPod, twoWriters>>
     ELSE LET r == RouteOf[m.c] IN
          /\ floor' = [floor EXCEPT ![m.d] = Max(@, m.v)]
          /\ saved' = saved \cup {m.c}
          /\ replies' = replies \cup {[t |-> m.t, c |-> m.c]}
          /\ twoWriters' = (twoWriters \/ (accVer[r] > m.v /\ accPod[r] # m.d)
                                       \/ (accVer[r] = m.v /\ accPod[r] # m.d))
          /\ IF m.v >= accVer[r]
             THEN /\ accVer' = [accVer EXCEPT ![r] = m.v]
                  /\ accPod' = [accPod EXCEPT ![r] = m.d]
             ELSE UNCHANGED <<accVer, accPod>>
  /\ UNCHANGED <<current, next, acks, voted, up, view, queue, crashes, seen, fmsgs, closed, inc, tok>>

\* Only in mode "fence": receiver p handles a fence call fm from a proposer.
\* A fence call is an empty request with the version header. The receiver
\* raises its floor first, then answers 200; the answer is its
\* acknowledgement, and the proposer keeps it in acks. (Break "ackFirst"
\* answers without raising the floor.)
\* The answer reaches the proposer in this same step. In the code it can come
\* late or never; the model may still leave it out, because the proposer uses
\* an answer only to decide whether it may commit. A late answer looks like a
\* proposer slow to commit, which the model has; a lost one only stops the
\* change from finishing. The code must keep it so: an answer means only
\* "p raised its floor to fm.v", and only Commit reads it. (Answers as their
\* own step made the full checks take days instead of hours.)
\* A closed receiver raises its floor too and stays closed, unless the call
\* carries its current start token: then it opens. A call with an old token
\* is refused (Break "closedStart" opens on any token).
OpensWith(fm) ==
  fm.t # 0 /\ (fm.t = inc[fm.d] \/ Break = "closedStart")

HandleFence(fm) ==
  /\ fm \in fmsgs /\ up[fm.d]
  /\ fmsgs' = fmsgs \ {fm}
  /\ IF closed[fm.d] /\ fm.t # 0 /\ ~OpensWith(fm)
     THEN UNCHANGED <<floor, closed, acks>>
     ELSE /\ floor' = IF Break = "ackFirst" THEN floor
                      ELSE [floor EXCEPT ![fm.d] = Max(@, fm.v)]
          /\ closed' = IF OpensWith(fm) THEN [closed EXCEPT ![fm.d] = FALSE]
                       ELSE closed
          /\ acks' = [acks EXCEPT ![fm.q][fm.d] = Max(@, fm.v)]
  /\ UNCHANGED <<current, next, voted, up, view, queue, msgs, replies,
                 saved, accVer, accPod, twoWriters, crashes, seen, inc, tok>>

\* Receiver p crashes. It may happen at any moment, up to MaxCrashes times.
\* What it saved stays saved. Requests on the wire to it simply wait.
Crash(p) ==
  /\ up[p] /\ crashes < MaxCrashes
  /\ up' = [up EXCEPT ![p] = FALSE]
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<current, next, acks, voted, floor, view, queue, msgs, replies,
                 saved, accVer, accPod, twoWriters, seen, fmsgs, closed, inc, tok>>

\* Receiver p starts again. It reads nothing; its memory is gone, and so is
\* its floor unless FloorFile.
\* Mode "fence": floor 0, closed, with a new start token. It refuses every
\*               versioned request until a fence call with that token
\*               opens it. (Break "diskFloor": open, with the floor it had
\*               before, as if kept on disk. Break "blindRestart": open,
\*               floor 0.)
\* Mode "vote":  open, floor 0.
Restart(p) ==
  /\ ~up[p]
  /\ up' = [up EXCEPT ![p] = TRUE]
  /\ floor' = [floor EXCEPT ![p] =
                  IF Break = "diskFloor" \/ FloorFile THEN @ ELSE 0]
  /\ closed' = [closed EXCEPT ![p] =
                  Mode = "fence" /\ Break \notin {"diskFloor", "blindRestart"}]
  /\ inc' = [inc EXCEPT ![p] = @ + 1]
  /\ UNCHANGED <<current, next, acks, voted, view, queue, msgs, replies, saved,
                 accVer, accPod, twoWriters, crashes, seen, fmsgs, tok>>

(* ------------------------------ proposer -------------------------------- *)

\* Several pods may act as proposer at once (only one should, but a frozen
\* proposer can wake up after another took over). Each one reads the store,
\* decides, and then writes with compare-and-swap: the write goes through
\* only if the store still holds the versions it read (current and next).
\* Otherwise the write is refused and the proposer reads again.
\* (Break "blindWrite" leaves the check out.)
CanWrite(q) == Break = "blindWrite" \/ <<current, next>> = seen[q]

\* Proposer q reads the store again.
\* WHEN: what it saw is out of date.
ReadStore(q) ==
  /\ seen[q] # <<current, next>>
  /\ seen' = [seen EXCEPT ![q] = <<current, next>>]
  /\ UNCHANGED <<current, next, acks, voted, up, floor, view, queue, msgs,
                 replies, saved, accVer, accPod, twoWriters, crashes, fmsgs,
                 closed, inc, tok>>

\* The version proposer q fences receivers at: the pending one it read, or
\* else the committed one. Used to open a started receiver, and with FenceAll
\* for every fence call.
FenceVersion(q) == IF seen[q][2] # 0 THEN seen[q][2] ELSE seen[q][1]

\* Proposer q sends receiver p a fence call.
\* WHEN: p is in the ring q read as committed, and p has not answered for
\*       the pending version yet. With FenceAll: any receiver, at any time,
\*       at FenceVersion(q).
FenceCall(q, p) ==
  /\ Mode = "fence"
  /\ FenceAll \/ (p \in Members[seen[q][1]] /\ seen[q][2] # 0 /\ acks[q][p] < seen[q][2])
  /\ LET fm == [q |-> q, d |-> p, v |-> IF FenceAll THEN FenceVersion(q) ELSE seen[q][2], t |-> 0]
     IN /\ fm \notin fmsgs
        /\ fmsgs' = fmsgs \cup {fm}
  /\ UNCHANGED <<current, next, acks, voted, up, floor, view, queue, msgs,
                 replies, saved, accVer, accPod, twoWriters, crashes, seen, closed, inc, tok>>

\* Proposer q asks a started receiver p for its start token.
\* WHEN: p runs, is closed ("not ready"), and q does not have its token yet.
\* In the code: a closed receiver names its token in a reply header of every
\* answer, such as the 200 to a fence call without a token. The proposer must
\* read the store after it got the token, so that the version it opens with
\* is no older than the start. In the model the read is part of this step: a
\* later read is the same as this one followed by ReadStore when the store
\* changed. (A separate step made the two-proposer check a fifth longer.)
GetToken(q, p) ==
  /\ Mode = "fence" /\ up[p] /\ closed[p] /\ tok[q][p] # inc[p]
  /\ tok' = [tok EXCEPT ![q][p] = inc[p]]
  /\ seen' = [seen EXCEPT ![q] = <<current, next>>]
  /\ UNCHANGED <<current, next, acks, voted, up, floor, view, queue, msgs,
                 replies, saved, accVer, accPod, twoWriters, crashes,
                 fmsgs, closed, inc>>

\* Proposer q opens receiver p: a fence call with the version it read and
\* p's start token.
\* WHEN: q has a token for p (and read the store when it got it).
OpenCall(q, p) ==
  /\ Mode = "fence" /\ tok[q][p] # 0
  /\ LET fm == [q |-> q, d |-> p, v |-> FenceVersion(q), t |-> tok[q][p]]
     IN /\ fm \notin fmsgs
        /\ fmsgs' = fmsgs \cup {fm}
  /\ UNCHANGED <<current, next, acks, voted, up, floor, view, queue, msgs,
                 replies, saved, accVer, accPod, twoWriters, crashes, seen,
                 closed, inc, tok>>

\* Proposer q starts a ring change.
\* WHEN: in what it read, no change is pending and the last version is not
\*       reached yet; and the compare-and-swap lets the write through.
\* WHAT: it writes its read version as committed and the one after it as
\*       pending. The write holds both numbers, as the store's record does.
Propose(q) ==
  /\ seen[q][2] = 0 /\ seen[q][1] < MaxVer
  /\ CanWrite(q)
  /\ current' = seen[q][1] /\ next' = seen[q][1] + 1
  /\ seen' = [seen EXCEPT ![q] = <<seen[q][1], seen[q][1] + 1>>]
  /\ UNCHANGED <<acks, voted, up, floor, view, queue, msgs, replies,
                 saved, accVer, accPod, twoWriters, crashes, fmsgs, closed, inc, tok>>

\* Proposer q commits the pending change it read.
\* WHEN, mode "fence": every receiver of the ring it read as committed has
\*                     acknowledged the pending version, or is really down;
\*                     and the compare-and-swap lets the write through.
\* WHEN, mode "vote":  some sender voted. A sender that stays silent is
\*                     treated as "its lease ran out" and is not waited for.
\*                     That is the weakness of the draft.
\* WHAT: the pending version becomes the committed one, nothing is pending.
Commit(q) ==
  /\ seen[q][2] # 0
  /\ CanWrite(q)
  /\ IF Mode = "fence"
     THEN Break = "falseGone" \/
          \A p \in Members[seen[q][1]] : acks[q][p] >= seen[q][2] \/ ~up[p]
     ELSE voted # {}
  /\ current' = seen[q][2] /\ next' = 0
  /\ seen' = [seen EXCEPT ![q] = <<seen[q][2], 0>>]
  /\ UNCHANGED <<acks, voted, up, floor, view, queue, msgs, replies, saved,
                 accVer, accPod, twoWriters, crashes, fmsgs, closed, inc, tok>>

(* ------------------- every step the world can take ---------------------- *)

\* One step of the world is any one of the actions above, for any sender,
\* receiver, call, request or reply. The checker tries them all.
Next ==
  \/ \E t \in T1, c \in Calls : Send(t, c)
  \/ \E t \in T1 : Switch(t) \/ Vote(t)
  \/ \E rep \in replies : GotReply(rep)
  \/ \E m \in msgs : Handle(m)
  \/ \E p \in T2 : Crash(p) \/ Restart(p)
  \/ \E fm \in fmsgs : HandleFence(fm)
  \/ \E q \in Proposers, p \in T2 : FenceCall(q, p) \/ GetToken(q, p) \/ OpenCall(q, p)
  \/ \E q \in Proposers : ReadStore(q) \/ Propose(q) \/ Commit(q)

\* Fairness: "a step that stays possible is taken at some point".
\* Without it the checker could say "the change never finishes" simply
\* because a pod chose to do nothing forever. It is only used for the two
\* "finishes in the end" rules below, not for the safety rules.
\* Crash is left out on purpose: nothing is ever forced to crash.
Fairness ==
  /\ \A t \in T1, c \in Calls : WF_vars(Send(t, c))
  /\ \A t \in T1 : WF_vars(Switch(t))
  /\ \A t \in T1, c \in Calls : WF_vars(GotReply([t |-> t, c |-> c]))
  /\ \A m \in AllMsgs : WF_vars(Handle(m))
  /\ \A p \in T2 : WF_vars(Restart(p))
  /\ \A q \in Proposers, p \in T2 : WF_vars(FenceCall(q, p))
                                    /\ WF_vars(GetToken(q, p)) /\ WF_vars(OpenCall(q, p))
  /\ \A q \in Proposers, p \in T2, v \in 1..MaxVer, t \in 0..MaxCrashes :
       /\ WF_vars(HandleFence([q |-> q, d |-> p, v |-> v, t |-> t]))
  /\ \A q \in Proposers : WF_vars(ReadStore(q)) /\ WF_vars(Propose(q))
                         /\ WF_vars(Commit(q))

\* The whole model: start in Init, then take Next steps, fairly.
Spec == Init /\ [][Next]_vars /\ Fairness

\* Limits on the network, used only by broken-on-purpose checks, so the
\* checker finds their failure in minutes, not hours. They hide some orders of
\* steps, so the real algorithm is never checked with one. A broken check must
\* still leave room for the steps its failure needs: one that finds nothing
\* under a limit proves nothing.

\* At most one message of any kind on the network at a time: requests, their
\* replies, and fence calls. "blindWrite" uses it: its failure
\* is 26 steps deep, each step waiting for the one before, and a looser limit
\* leaves billions of states before that depth.
OneMessageInFlight == Cardinality(msgs) + Cardinality(replies)
                      + Cardinality(fmsgs) <= 1

\* One request at a time, but room for two fence calls.
\* "closedStart" uses it: its failure has an old call that opens a receiver
\* still on the wire while the proposer fences another receiver for the next
\* ring.
SmallNetTwoFenceCalls == Cardinality(msgs) <= 1 /\ Cardinality(fmsgs) <= 2

\* The proposers are interchangeable: nothing in the model tells pa from pb.
\* The two senders are too, each with its own call: swapping ta with tb and
\* a with b at once changes nothing. Swapping lets the checker visit only one
\* of each group of mirror-image states, a quarter of the work with two
\* proposers. Safety checks only: with "in the end" rules it can miss a failure.
SenderSwap == {[x \in {ta, tb, a, b} |-> x],
               (ta :> tb) @@ (tb :> ta) @@ (a :> b) @@ (b :> a)}
ProposerAndSenderSymmetry == {p @@ s : p \in Permutations(Proposers), s \in SenderSwap}

(*****************************************************************************)
(* PART 3: THE RULES                                                         *)
(*****************************************************************************)

\* Rule 1, must hold in EVERY state: never two writers.
\* No receiver accepts a route after a newer owner already accepted it.
OneWriter == ~twoWriters

\* Rule 2, must hold in EVERY state: nothing is lost.
\* Every call is either still on its sender's disk or saved by a receiver.
NothingLost == \A c \in Calls : c \in saved \/ c \in queue[Home[c]]

\* Rule 5, must hold in EVERY state: a request only ever goes to the owner
\* that its own version number names. So a receiver that accepts a request
\* is always the right owner for that version.
OnlyOwnerGetsRequest ==
  \A m \in msgs : m.d = Owner[m.v][RouteOf[m.c]]

\* Rule 6, must hold in EVERY state: a commit never comes before the fencing.
\* Once version N is committed, every running receiver of ring N-1 refuses
\* everything below N.
FencedBeforeCommit ==
  current > 1 => \A p \in Members[current - 1] :
                  (up[p] /\ ~closed[p]) => floor[p] >= current

\* Rule 7, must hold in EVERY step: versions and floors never go down.
\* "[][ ... ]_vars" reads "in every step, ... holds".
\* (A receiver that crashes forgets its floor; that is fine, because it reads
\* the store again before it accepts anything.)
NeverGoesDown ==
  [][ /\ current' >= current
      /\ \A p \in T2 : (up[p] /\ up'[p]) => floor'[p] >= floor[p] ]_vars

\* Rule 3, about the END of every run: ring changes finish.
\* "<>[]" reads "from some moment on, forever".
ChangesFinish == <>[](current = MaxVer)

\* Rule 4, about the END of every run: every call ends up saved.
\* "<>" reads "at some moment".
AllSaved == \A c \in Calls : <>(c \in saved)
===============================================================================
