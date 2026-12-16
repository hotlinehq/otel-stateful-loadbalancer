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
(* The boundary says "change files up to B may be deleted". Each boundary  *)
(* is an empty file named by its value, such as boundary.6; the boundary   *)
(* is the highest such name (0 if none), so one listing shows it.          *)
(*   - A cleaner lists the folder and wants the boundary at newest - Keep. *)
(*     If that is higher, it creates the boundary file of that value.       *)
(*   - It then deletes change files up to a boundary it knows is durable:  *)
(*     one it listed, or one it created; lowest first.                     *)
(*   - It deletes old boundary files, lowest first, keeping the highest    *)
(*     two it knows of.                                                     *)
(*   - A writer, after its link, lists the boundary: if its new file is at *)
(*     or below it, the write is a conflict, never a success.              *)
(*   - Every read starts from a listing of the folder, walks forward from  *)
(*     the highest change file listed while the next name exists, lists    *)
(*     the boundary again, and trusts only a file above it.                *)
(*                                                                           *)
(* Each step is one call to the file system: a listing, a read, a create   *)
(* or a delete of one name, done in one step by it. Only Confirm makes no  *)
(* call: the writer answers success. A process that takes no step for a    *)
(* while is paused, for as long as the checker likes: no clocks.           *)
(*****************************************************************************)

EXTENDS Naturals, FiniteSets, TLC

\* Values given in the .cfg file:
\*   Writers, Cleaners  the processes that swap, and that clean up.
\*   MaxFile    the highest change file number in the model.
\*   Keep       how many change files behind the newest the boundary stays.
\*   Break      "none", or one rule left out on purpose:
\*                "noCheck"     a writer confirms right after its link;
\*                "deleteFirst" a cleaner deletes up to the boundary it wants
\*                              before it has created it;
\*                "overwrite"   one boundary file, replaced without a check
\*                              (Peter's first idea, on a file system);
\*                "lowestName"  the boundary is read from the lowest
\*                              boundary name, not the highest.
CONSTANTS Writers, Cleaners, MaxFile, Keep, Break

ASSUME Break \in {"none", "noCheck", "deleteFirst", "overwrite", "lowestName"}

Reader == "reader"
Readers == Writers \cup {Reader}
Numbers == 1..MaxFile
NONE == 0                     \* files[n] = NONE: no file has the name n.

VARIABLES
    files,      \* files[n]: NONE, or which creation of the name n this is
                \* (1 = the first, the real one; more = a stray).
    created,    \* created[n]: how many times the name n was made.
    bounds,     \* the values of the boundary files present.
    newestConfirmed,  \* the highest number a writer confirmed (0 if none).
    strayConfirmed,   \* TRUE once a writer confirmed a stray.
    pc, lo, at, seen, made,  \* readers and writers: step, the newest
                \* confirmed number when the read began, where the read is,
                \* what it saw there, the creation a writer made.
    cpc, cwant, cknown, ctrim, clast  \* cleaners: step, the boundary
                \* wanted, a boundary known to be durable, the boundary
                \* files below ctrim may go, the last name it deleted.

vars == <<files, created, bounds, newestConfirmed, strayConfirmed,
          pc, lo, at, seen, made, cpc, cwant, cknown, ctrim, clast>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Present == {n \in Numbers : files[n] # NONE}
Newest == IF Present = {} THEN 0 ELSE Max(Present)
Boundary == IF bounds = {} THEN 0
            ELSE IF Break = "lowestName" THEN Min(bounds) ELSE Max(bounds)
\* The second highest of a set of boundaries: the ones below it may go.
SecondHighest(S) == IF Cardinality(S) < 2 THEN 0 ELSE Max(S \ {Max(S)})
Wanted == IF Newest > Keep THEN Newest - Keep ELSE 0
EverMade == {n \in Numbers : created[n] > 0}
TopMade == IF EverMade = {} THEN 0 ELSE Max(EverMade)

Init ==
    /\ files = [n \in Numbers |-> NONE]
    /\ created = [n \in Numbers |-> 0]
    /\ bounds = {}
    /\ newestConfirmed = 0
    /\ strayConfirmed = FALSE
    /\ pc = [p \in Readers |-> "idle"]
    /\ lo = [p \in Readers |-> 0]
    /\ at = [p \in Readers |-> 0]
    /\ seen = [p \in Readers |-> 0]
    /\ made = [p \in Readers |-> 0]
    /\ cpc = [c \in Cleaners |-> "idle"]
    /\ cwant = [c \in Cleaners |-> 0]
    /\ cknown = [c \in Cleaners |-> 0]
    /\ ctrim = [c \in Cleaners |-> 0]
    /\ clast = [c \in Cleaners |-> 0]

-----------------------------------------------------------------------------
(* Reading, the same for the reader and for a writer before it swaps.     *)
(* lo is the newest confirmed write when the reader began: a fresh read   *)
(* must not answer anything older.                                         *)

CleanersSame == UNCHANGED <<bounds, cpc, cwant, cknown, ctrim, clast>>
confirmed == <<newestConfirmed, strayConfirmed>>

\* A reader or writer that goes idle forgets what it read: Start reads it all
\* again, so keeping old values would only count the same state many times.
Forget(p) ==
    /\ pc' = [pc EXCEPT ![p] = "idle"]
    /\ lo' = [lo EXCEPT ![p] = 0]
    /\ at' = [at EXCEPT ![p] = 0]
    /\ seen' = [seen EXCEPT ![p] = 0]
    /\ made' = [made EXCEPT ![p] = 0]

\* List the folder. The walk then reads from the highest change file
\* listed: at is the one before it, and nothing is seen yet.
Start(p) ==
    /\ pc[p] = "idle"
    /\ pc' = [pc EXCEPT ![p] = "walk"]
    /\ lo' = IF p = Reader THEN [lo EXCEPT ![p] = newestConfirmed] ELSE lo
    /\ at' = [at EXCEPT ![p] = IF Newest > 0 THEN Newest - 1 ELSE 0]
    /\ seen' = [seen EXCEPT ![p] = NONE]
    /\ UNCHANGED <<files, created, confirmed, made>> /\ CleanersSame

\* Read the next name: go on if it is there, else stop.
Walk(p) ==
    /\ pc[p] = "walk"
    /\ IF at[p] < MaxFile /\ files[at[p] + 1] # NONE
       THEN /\ at' = [at EXCEPT ![p] = @ + 1]
            /\ seen' = [seen EXCEPT ![p] = files[at[p] + 1]]
            /\ UNCHANGED pc
       ELSE /\ pc' = [pc EXCEPT ![p] = "check"]
            /\ UNCHANGED <<at, seen>>
    /\ UNCHANGED <<files, created, confirmed, lo, made>> /\ CleanersSame

\* List the boundary. Trust the file reached if it is above the boundary;
\* otherwise start again.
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

\* After the link, list the boundary: at or below it is a conflict.
Check(w) ==
    /\ pc[w] = "linked"
    /\ IF at[w] + 1 > Boundary
       THEN /\ pc' = [pc EXCEPT ![w] = "confirm"]
            /\ UNCHANGED <<lo, at, seen, made>>
       ELSE Forget(w)
    /\ UNCHANGED <<files, created, confirmed>> /\ CleanersSame

\* The writer answers success: no call to the file system.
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
    /\ cwant' = [cwant EXCEPT ![c] = 0]
    /\ cknown' = [cknown EXCEPT ![c] = 0]
    /\ ctrim' = [ctrim EXCEPT ![c] = 0]
    /\ clast' = [clast EXCEPT ![c] = 0]

\* List the folder: the newest change file and the boundary files. The
\* boundary files it may trim are those below the second highest, its own
\* counted if it will make one.
Look(c) ==
    /\ cpc[c] = "idle"
    /\ IF Break = "deleteFirst"
       THEN /\ cpc' = [cpc EXCEPT ![c] = "delete"]
            /\ UNCHANGED cwant
            /\ cknown' = [cknown EXCEPT ![c] = Max({Boundary, Wanted})]
       ELSE IF Wanted > Boundary
       THEN /\ cpc' = [cpc EXCEPT ![c] = "advance"]
            /\ cwant' = [cwant EXCEPT ![c] = Wanted]
            /\ UNCHANGED cknown
       ELSE /\ cpc' = [cpc EXCEPT ![c] = "delete"]
            /\ UNCHANGED cwant
            /\ cknown' = [cknown EXCEPT ![c] = Boundary]
    /\ ctrim' = [ctrim EXCEPT ![c] =
                   SecondHighest(IF Wanted > Boundary THEN bounds \cup {Wanted}
                                 ELSE bounds)]
    /\ UNCHANGED <<files, created, bounds, clast>> /\ ReadersSame

\* Create the boundary file of the wanted value. If the name is taken, a
\* file of that value is there already: the same boundary. With
\* "overwrite", one file replaced without a check.
Advance(c) ==
    /\ cpc[c] = "advance"
    /\ bounds' = IF Break = "overwrite" THEN {cwant[c]} ELSE bounds \cup {cwant[c]}
    /\ cknown' = [cknown EXCEPT ![c] = cwant[c]]
    /\ cwant' = [cwant EXCEPT ![c] = 0]
    /\ cpc' = [cpc EXCEPT ![c] = "delete"]
    /\ UNCHANGED <<files, created, ctrim, clast>> /\ ReadersSame

\* Delete one change file up to the boundary it knows is durable, above the
\* last one it deleted, or finish. The code deletes only names it listed,
\* which this allows too.
Delete(c) ==
    /\ cpc[c] = "delete"
    /\ \/ \E n \in Present :
            /\ clast[c] < n /\ n <= cknown[c]
            /\ files' = [files EXCEPT ![n] = NONE]
            /\ clast' = [clast EXCEPT ![c] = n]
            /\ UNCHANGED cpc
       \/ /\ cpc' = [cpc EXCEPT ![c] = "trim"]
          /\ clast' = [clast EXCEPT ![c] = 0]
          /\ UNCHANGED files
    /\ UNCHANGED <<created, bounds, cwant, cknown, ctrim>> /\ ReadersSame

\* Delete one boundary file below ctrim, above the last one it deleted, or
\* finish.
Trim(c) ==
    /\ cpc[c] = "trim"
    /\ \/ \E v \in bounds :
            /\ clast[c] < v /\ v < ctrim[c]
            /\ bounds' = bounds \ {v}
            /\ clast' = [clast EXCEPT ![c] = v]
            /\ UNCHANGED <<cpc, cwant, cknown, ctrim>>
       \/ /\ CleanerForgets(c)
          /\ UNCHANGED bounds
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
