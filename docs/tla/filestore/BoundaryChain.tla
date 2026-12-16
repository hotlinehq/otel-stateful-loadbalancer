---------------------------- MODULE BoundaryChain ----------------------------
(*****************************************************************************)
(* The file store's cleanup with a boundary instead of delete marks and     *)
(* clocks, after SlateDB's RFC 0026 ("Garbage Collector Boundary Files for  *)
(* Sequenced Metadata"), adapted to a file system, which has no "overwrite *)
(* only if unchanged".                                                      *)
(*                                                                           *)
(* Change files are named by a count: 1, 2, 3, ... A writer that read file  *)
(* n makes n+1 by exclusive create (link), refused if the name is taken.    *)
(* Deleting a file frees its name, so a writer that read n long ago could   *)
(* make n+1 again after n+1 was deleted: a stray file.                      *)
(*                                                                           *)
(* The boundary says "change files up to B may be deleted". It is kept as  *)
(* numbered boundary files 1, 2, 3, ..., each holding a value and made by  *)
(* exclusive create; the boundary is the value in the highest-numbered     *)
(* boundary file present (0 if none).                                       *)
(*   - A cleaner reads the newest change file and the boundary, and wants  *)
(*     the boundary at newest - Keep. If that is higher, it creates the     *)
(*     next boundary file; if the name is taken, it starts again.           *)
(*   - A cleaner deletes change files only up to a boundary it knows is    *)
(*     durable: one it read, or one it created.                            *)
(*   - A cleaner deletes old boundary files, keeping the newest two.       *)
(*   - A writer, after its link, reads the boundary: if its new file is at *)
(*     or below it, the write is a conflict, never a success.              *)
(*   - Every read starts from a listing of the folder (the highest change  *)
(*     file), walks forward while the next name exists, and trusts only a  *)
(*     file above the boundary.                                             *)
(*                                                                           *)
(* Each step is one call to the file system, done in one step by it. A     *)
(* process that takes no step for a while is paused, for as long as the    *)
(* checker likes: no clocks.                                                *)
(*****************************************************************************)

EXTENDS Naturals, FiniteSets, TLC

\* Values given in the .cfg file:
\*   Writers, Cleaners  the processes that swap, and that clean up.
\*   MaxFile    the highest change file number in the model.
\*   MaxBound   the highest boundary file number in the model.
\*   Keep       how many change files behind the newest the boundary stays.
\*   Break      "none", or one rule left out on purpose:
\*                "noCheck"     a writer confirms right after its link;
\*                "deleteFirst" a cleaner deletes up to the boundary it wants
\*                              before it has created it;
\*                "overwrite"   one boundary file, replaced without a check
\*                              (Peter's first idea, on a file system);
\*                "lowestName"  the boundary is read from the lowest-numbered
\*                              boundary file, not the highest.
CONSTANTS Writers, Cleaners, MaxFile, MaxBound, Keep, Break

ASSUME Break \in {"none", "noCheck", "deleteFirst", "overwrite", "lowestName"}

Reader == "reader"
Readers == Writers \cup {Reader}
Numbers == 1..MaxFile
Bounds == 1..MaxBound
NONE == 0                     \* files[n] = NONE: no file has the name n.
GONE == MaxFile + 1           \* bfiles[k] = GONE: no boundary file k.

VARIABLES
    files,      \* files[n]: NONE, or which creation of the name n this is
                \* (1 = the first, the real one; more = a stray).
    created,    \* created[n]: how many times the name n was made.
    bfiles,     \* bfiles[k]: the value in boundary file k, or GONE.
    newestConfirmed,  \* the highest number a writer confirmed (0 if none).
    strayConfirmed,   \* TRUE once a writer confirmed a stray.
    pc, lo, at, seen, made,  \* readers and writers: step, the newest
                \* confirmed number when the read began, where the read is,
                \* what it saw there, the creation a writer made.
    cpc, ck, cv, cwant, cknown  \* cleaners: step, highest boundary file
                \* read and its value, the boundary wanted, a boundary known
                \* to be durable.

vars == <<files, created, bfiles, newestConfirmed, strayConfirmed, pc, lo, at, seen, made,
          cpc, ck, cv, cwant, cknown>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Present == {n \in Numbers : files[n] # NONE}
Newest == IF Present = {} THEN 0 ELSE Max(Present)
BPresent == {k \in Bounds : bfiles[k] # GONE}
\* The boundary file a reader uses: the highest-numbered one.
BFile == IF BPresent = {} THEN 0
         ELSE IF Break = "lowestName" THEN Min(BPresent) ELSE Max(BPresent)
Boundary == IF BFile = 0 THEN 0 ELSE bfiles[BFile]
EverMade == {n \in Numbers : created[n] > 0}
TopMade == IF EverMade = {} THEN 0 ELSE Max(EverMade)
Seen(n) == IF n = 0 THEN 0 ELSE files[n]

Init ==
    /\ files = [n \in Numbers |-> NONE]
    /\ created = [n \in Numbers |-> 0]
    /\ bfiles = [k \in Bounds |-> GONE]
    /\ newestConfirmed = 0
    /\ strayConfirmed = FALSE
    /\ pc = [p \in Readers |-> "idle"]
    /\ lo = [p \in Readers |-> 0]
    /\ at = [p \in Readers |-> 0]
    /\ seen = [p \in Readers |-> 0]
    /\ made = [p \in Readers |-> 0]
    /\ cpc = [c \in Cleaners |-> "idle"]
    /\ ck = [c \in Cleaners |-> 0]
    /\ cv = [c \in Cleaners |-> 0]
    /\ cwant = [c \in Cleaners |-> 0]
    /\ cknown = [c \in Cleaners |-> 0]

-----------------------------------------------------------------------------
(* Reading, the same for the reader and for a writer before it swaps.     *)
(* lo is the newest confirmed write when the reader began: a fresh read   *)
(* must not answer anything older.                                         *)

CleanersSame == UNCHANGED <<bfiles, cpc, ck, cv, cwant, cknown>>
confirmed == <<newestConfirmed, strayConfirmed>>

\* A reader or writer that goes idle forgets what it read: Start reads it all
\* again, so keeping old values would only count the same state many times.
Forget(p) ==
    /\ pc' = [pc EXCEPT ![p] = "idle"]
    /\ lo' = [lo EXCEPT ![p] = 0]
    /\ at' = [at EXCEPT ![p] = 0]
    /\ seen' = [seen EXCEPT ![p] = 0]
    /\ made' = [made EXCEPT ![p] = 0]

Start(p) ==
    /\ pc[p] = "idle"
    /\ pc' = [pc EXCEPT ![p] = "walk"]
    /\ lo' = IF p = Reader THEN [lo EXCEPT ![p] = newestConfirmed] ELSE lo
    /\ at' = [at EXCEPT ![p] = Newest]               \* from a listing
    /\ seen' = [seen EXCEPT ![p] = Seen(Newest)]
    /\ UNCHANGED <<files, created, confirmed, made>> /\ CleanersSame

Walk(p) ==
    /\ pc[p] = "walk"
    /\ IF at[p] < MaxFile /\ files[at[p] + 1] # NONE
       THEN /\ at' = [at EXCEPT ![p] = @ + 1]
            /\ seen' = [seen EXCEPT ![p] = files[at[p] + 1]]
            /\ UNCHANGED pc
       ELSE /\ pc' = [pc EXCEPT ![p] = "check"]
            /\ UNCHANGED <<at, seen>>
    /\ UNCHANGED <<files, created, confirmed, lo, made>> /\ CleanersSame

\* Trust the file reached if it is above the boundary; otherwise start again.
Trust(p) ==
    /\ pc[p] = "check"
    /\ IF \/ at[p] = 0 /\ Boundary = 0
          \/ seen[p] # NONE /\ at[p] > Boundary
       THEN /\ pc' = [pc EXCEPT ![p] = IF p = Reader THEN "done" ELSE "read"]
            \* A writer needs only where it is, not what it saw there.
            /\ seen' = IF p = Reader THEN seen ELSE [seen EXCEPT ![p] = 0]
            /\ UNCHANGED <<lo, at, made>>
       ELSE Forget(p)
    /\ UNCHANGED <<files, created, confirmed>> /\ CleanersSame

ReadAgain ==
    /\ pc[Reader] = "done"
    /\ Forget(Reader)
    /\ UNCHANGED <<files, created, confirmed>> /\ CleanersSame

-----------------------------------------------------------------------------
(* Writers, after a read they trusted. *)

Link(w) ==
    LET n == at[w] + 1 IN
    /\ pc[w] = "read"
    /\ IF n <= MaxFile /\ files[n] = NONE
       THEN /\ files' = [files EXCEPT ![n] = created[n] + 1]
            /\ created' = [created EXCEPT ![n] = @ + 1]
            /\ made' = [made EXCEPT ![w] = created[n] + 1]
            /\ pc' = [pc EXCEPT ![w] = IF Break = "noCheck" THEN "confirm" ELSE "linked"]
            /\ UNCHANGED <<lo, at, seen>>
       ELSE /\ Forget(w)                            \* taken: a conflict
            /\ UNCHANGED <<files, created>>
    /\ UNCHANGED confirmed /\ CleanersSame

\* After the link: at or below the boundary is a conflict.
Check(w) ==
    /\ pc[w] = "linked"
    /\ IF at[w] + 1 > Boundary
       THEN /\ pc' = [pc EXCEPT ![w] = "confirm"]
            /\ UNCHANGED <<lo, at, seen, made>>
       ELSE Forget(w)
    /\ UNCHANGED <<files, created, confirmed>> /\ CleanersSame

Confirm(w) ==
    /\ pc[w] = "confirm"
    /\ newestConfirmed' = Max({newestConfirmed, at[w] + 1})
    /\ strayConfirmed' = (strayConfirmed \/ made[w] # 1)
    /\ Forget(w)
    /\ UNCHANGED <<files, created>> /\ CleanersSame

-----------------------------------------------------------------------------
(* Cleaners. Each may pause between any two steps. *)

ReadersSame == UNCHANGED <<pc, lo, at, seen, made, confirmed>>

\* A cleaner that goes idle forgets what it read, as readers do.
CleanerForgets(c) ==
    /\ cpc' = [cpc EXCEPT ![c] = "idle"]
    /\ ck' = [ck EXCEPT ![c] = 0]
    /\ cv' = [cv EXCEPT ![c] = 0]
    /\ cwant' = [cwant EXCEPT ![c] = 0]
    /\ cknown' = [cknown EXCEPT ![c] = 0]

\* After Advance only the known boundary is used: forget the rest.
Done(c) ==
    /\ ck' = [ck EXCEPT ![c] = 0]
    /\ cv' = [cv EXCEPT ![c] = 0]
    /\ cwant' = [cwant EXCEPT ![c] = 0]

\* List the folder: the newest change file and the highest boundary file.
Look(c) ==
    /\ cpc[c] = "idle"
    /\ ck' = [ck EXCEPT ![c] = BFile]
    /\ cv' = [cv EXCEPT ![c] = Boundary]
    /\ cwant' = [cwant EXCEPT ![c] = IF Newest > Keep THEN Newest - Keep ELSE 0]
    /\ cpc' = [cpc EXCEPT ![c] = IF Break = "deleteFirst" THEN "delete" ELSE "advance"]
    /\ cknown' = [cknown EXCEPT ![c] = IF Break = "deleteFirst"
                                       THEN Max({Boundary, IF Newest > Keep THEN Newest - Keep ELSE 0})
                                       ELSE Boundary]
    /\ UNCHANGED <<files, created, bfiles>> /\ ReadersSame

\* Raise the boundary if wanted: create the next boundary file, only if the
\* name is free. With "overwrite", one file replaced without a check.
Advance(c) ==
    /\ cpc[c] = "advance"
    /\ IF cwant[c] <= cv[c]
       THEN /\ cpc' = [cpc EXCEPT ![c] = "delete"]
            /\ Done(c)
            /\ UNCHANGED <<bfiles, cknown>>
       ELSE IF Break = "overwrite"
       THEN /\ bfiles' = [bfiles EXCEPT ![1] = cwant[c]]
            /\ cknown' = [cknown EXCEPT ![c] = cwant[c]]
            /\ cpc' = [cpc EXCEPT ![c] = "delete"]
            /\ Done(c)
       ELSE IF ck[c] < MaxBound /\ bfiles[ck[c] + 1] = GONE
       THEN /\ bfiles' = [bfiles EXCEPT ![ck[c] + 1] = cwant[c]]
            /\ cknown' = [cknown EXCEPT ![c] = cwant[c]]
            /\ cpc' = [cpc EXCEPT ![c] = "delete"]
            /\ Done(c)
       ELSE /\ CleanerForgets(c)                    \* taken: look again
            /\ UNCHANGED bfiles
    /\ UNCHANGED <<files, created>> /\ ReadersSame

\* Delete change files up to the boundary it knows is durable, lowest
\* first, or finish. It may stop or pause after any one of them.
Delete(c) ==
    /\ cpc[c] = "delete"
    /\ \/ /\ Present # {}
          /\ Min(Present) <= cknown[c]
          /\ files' = [files EXCEPT ![Min(Present)] = NONE]
          /\ UNCHANGED cpc
       \/ /\ cpc' = [cpc EXCEPT ![c] = "trim"]
          /\ UNCHANGED files
    /\ UNCHANGED <<created, bfiles, ck, cv, cwant, cknown>> /\ ReadersSame

\* Delete old boundary files, lowest first, keeping the newest two, or
\* finish.
Trim(c) ==
    /\ cpc[c] = "trim"
    /\ \/ /\ BPresent # {}
          /\ \E j \in BPresent : j >= Min(BPresent) + 2
          /\ bfiles' = [bfiles EXCEPT ![Min(BPresent)] = GONE]
          /\ UNCHANGED <<cpc, ck, cv, cwant, cknown>>
       \/ /\ CleanerForgets(c)
          /\ UNCHANGED bfiles
    /\ UNCHANGED <<files, created>> /\ ReadersSame

-----------------------------------------------------------------------------

Next ==
    \/ \E p \in Readers : Start(p) \/ Walk(p) \/ Trust(p)
    \/ ReadAgain
    \/ \E w \in Writers : Link(w) \/ Check(w) \/ Confirm(w)
    \/ \E c \in Cleaners : Look(c) \/ Advance(c) \/ Delete(c) \/ Trim(c)

Spec == Init /\ [][Next]_vars

Symmetry == Permutations(Writers) \cup Permutations(Cleaners)

\* Strays can be made again and again; one stray per name is enough to show
\* every way one goes wrong, and keeps the number of states finite.
OneStrayEach == \A n \in Numbers : created[n] <= 2

-----------------------------------------------------------------------------
(* Rules checked in every state. *)

\* No writer confirms a stray: every confirmed write is the first file ever
\* made under its name.
NoStrayConfirmed == ~strayConfirmed

\* A finished read is fresh and real: not older than the newest write
\* confirmed when it began, and never a stray.
ReadIsFresh == pc[Reader] = "done" => /\ at[Reader] >= lo[Reader]
                                       /\ (at[Reader] = 0 \/ seen[Reader] = 1)

\* Cleanup never deletes the newest real file.
NewestKept == TopMade = 0 \/ files[TopMade] = 1

\* In every step: the boundary never goes down.
BoundaryNeverDown == [][Boundary' >= Boundary]_vars

=============================================================================
