------------------------------ MODULE FileChain ------------------------------
(*****************************************************************************)
(* A model of the file store's cleanup: can old change files, and later    *)
(* the marks that guard their deletion, be deleted while writers and       *)
(* readers run, with no writer ever confirming a write that no one will    *)
(* read, and no reader ever answering an old state?                        *)
(*                                                                           *)
(* The store keeps one file per change, named by a count: 1, 2, 3, ...      *)
(* A writer that read file n makes file n+1 by exclusive create (link):     *)
(* the file system refuses the name if a file has it. Deleting a file frees *)
(* its name, so a writer that read n long ago and paused could make n+1     *)
(* again after n+1 was deleted: a stray file.                                *)
(*                                                                           *)
(* The rule modelled here:                                                  *)
(*   - Files are grouped in blocks of BlockSize numbers. Before deleting    *)
(*     anything in a block, the cleaner creates the block's delete mark.    *)
(*   - After its link, a writer looks for the mark of its new file's block: *)
(*     none means the name was never freed, so the write is real. A reader  *)
(*     trusts the newest file it found only if neither its block nor the    *)
(*     next number's block is marked.                                       *)
(*   - Every read and every swap has a time limit, Limit, from the start of *)
(*     its read. Past it, a reader starts again and a writer gives up.      *)
(*   - The cleaner wipes a mark once it is Wait old and its block holds no  *)
(*     file, counting from its block's last delete. A process that read a   *)
(*     file of the block read it before that delete, so it is then older    *)
(*     than Wait, past its limit if Wait > Limit.                          *)
(*   - Every read starts from a listing of the folder, never from a number *)
(*     kept from before: the newest real file is always the highest name,  *)
(*     while a stray only ever has an old one.                             *)
(*                                                                           *)
(* Time: Tick makes every age one step older. Ages are counted on one     *)
(* clock here; the real store counts each on its own machine's boot-time   *)
(* clock, which needs clocks to tick at about the same speed.              *)
(*                                                                           *)
(* Each other step is one call to the file system, done in one step by it. *)
(* A process that takes no step for a while is paused; the checker tries   *)
(* every such order.                                                        *)
(*                                                                           *)
(* WORDS                                                                     *)
(*   link    give a finished file its final name, refused if it is taken.  *)
(*   stray   a file made under a name that was deleted before.             *)
(*   mark    a delete mark: a file saying "this block is being deleted".   *)
(*   age     how long ago a process started its read, or a mark was made.  *)
(*****************************************************************************)

EXTENDS Naturals, FiniteSets, TLC

\* Values given in the .cfg file:
\*   Writers    the processes that swap; each reads first, as a reader does.
\*   MaxFile    the highest file number in the model.
\*   BlockSize  how many numbers share one delete mark.
\*   Keep       how many numbers past a block the newest file must be before
\*              the block may be deleted.
\*   Limit      the oldest age at which a process may still act on its read.
\*   Wait       the age a mark must reach before it is wiped.
\*   Break      "none", or one rule left out on purpose:
\*                "noCheck"     a writer confirms right after its link;
\*                "deleteFirst" the cleaner deletes before it makes the mark;
\*                "noLimit"     processes have no time limit.
CONSTANTS Writers, MaxFile, BlockSize, Keep, Limit, Wait, Break

ASSUME Break \in {"none", "noCheck", "deleteFirst", "noLimit"}

Reader == "reader"
Procs == Writers \cup {Reader}
Numbers == 1..MaxFile
Blocks == {(n - 1) \div BlockSize : n \in Numbers}
NONE == 0                     \* files[n] = NONE: no file has the name n.
Block(n) == (n - 1) \div BlockSize
Older(a, top) == IF a < top THEN a + 1 ELSE top   \* ages stop at top

VARIABLES
    files,      \* files[n]: NONE, or which creation of the name n this is
                \* (1 = the first, the real one; more = a stray).
    created,    \* created[n]: how many times the name n was made.
    marks,      \* marks[b]: the age of block b's delete mark, or NONE as -1
    confirmed,  \* <<n, creation>> of every write a writer confirmed.
    pc,         \* each process's step
    age,        \* each process's age since it began its read
    lo,         \* the newest confirmed number when the read began
    at,         \* the number the read is at
    seen,       \* what it saw at that number (a creation, or NONE)
    made,       \* the creation a writer made
    cl          \* the cleaner's newest number, read fresh

vars == <<files, created, marks, confirmed, pc, age, lo, at, seen, made, cl>>

NoMark == Wait + 1            \* marks[b] = NoMark: block b has no mark
Marked(b) == marks[b] # NoMark
Present == {n \in Numbers : files[n] # NONE}
Newest == IF Present = {} THEN 0 ELSE CHOOSE n \in Present : \A m \in Present : m <= n
EverMade == {n \in Numbers : created[n] > 0}
TopMade == IF EverMade = {} THEN 0 ELSE CHOOSE n \in EverMade : \A m \in EverMade : m <= n
NewestConfirmed == IF confirmed = {} THEN 0
                   ELSE CHOOSE c \in {x[1] : x \in confirmed} : \A x \in confirmed : x[1] <= c
Seen(n) == IF n = 0 THEN 0 ELSE files[n]
InTime(p) == Break = "noLimit" \/ age[p] <= Limit

Init ==
    /\ files = [n \in Numbers |-> NONE]
    /\ created = [n \in Numbers |-> 0]
    /\ marks = [b \in Blocks |-> NoMark]
    /\ confirmed = {}
    /\ pc = [p \in Procs |-> "idle"]
    /\ age = [p \in Procs |-> 0]
    /\ lo = [p \in Procs |-> 0]
    /\ at = [p \in Procs |-> 0]
    /\ seen = [p \in Procs |-> 0]
    /\ made = [p \in Procs |-> 0]
    /\ cl = 0

-----------------------------------------------------------------------------
(* Reading, the same for the reader and for a writer before it swaps:      *)
(* start at the highest name in a listing of the folder, walk forward     *)
(* while the next name exists, then check                                 *)
(* the marks before trusting. lo is the newest confirmed write when the    *)
(* read began: a fresh read must not answer anything older.                *)

Start(p) ==
    /\ pc[p] = "idle"
    /\ pc' = [pc EXCEPT ![p] = "walk"]
    /\ age' = [age EXCEPT ![p] = 0]
    \* Only the reader's lo is checked; keeping the writers' at 0 keeps the
    \* model small.
    /\ lo' = IF p = Reader THEN [lo EXCEPT ![p] = NewestConfirmed] ELSE lo
    /\ at' = [at EXCEPT ![p] = Newest]          \* from a listing
    /\ seen' = [seen EXCEPT ![p] = Seen(Newest)]
    /\ UNCHANGED <<files, created, marks, confirmed, made, cl>>

Walk(p) ==
    /\ pc[p] = "walk"
    /\ IF at[p] < MaxFile /\ files[at[p] + 1] # NONE
       THEN /\ at' = [at EXCEPT ![p] = @ + 1]
            /\ seen' = [seen EXCEPT ![p] = files[at[p] + 1]]
            /\ UNCHANGED pc
       ELSE /\ pc' = [pc EXCEPT ![p] = "check"]
            /\ UNCHANGED <<at, seen>>
    /\ UNCHANGED <<files, created, marks, confirmed, age, lo, made, cl>>

\* Trust the file reached, or start again from a listing of the folder.
\* Past the time limit, start again from the beginning.
Trust(p) ==
    LET n == at[p]
        ok == /\ InTime(p)
              /\ (n = 0 \/ (seen[p] # NONE /\ ~Marked(Block(n))))
              /\ (n = MaxFile \/ ~Marked(Block(n + 1)))
        start == IF Present = {} THEN 0 ELSE Newest
    IN
    /\ pc[p] = "check"
    /\ IF ok
       THEN /\ pc' = [pc EXCEPT ![p] = IF p = Reader THEN "done" ELSE "read"]
            /\ UNCHANGED <<at, seen, age, lo>>
       ELSE IF InTime(p)
       THEN /\ pc' = [pc EXCEPT ![p] = "walk"]
            /\ at' = [at EXCEPT ![p] = start]
            /\ seen' = [seen EXCEPT ![p] = Seen(start)]
            /\ UNCHANGED <<age, lo>>
       ELSE /\ pc' = [pc EXCEPT ![p] = "idle"]
            /\ UNCHANGED <<at, seen, age, lo>>
    /\ UNCHANGED <<files, created, marks, confirmed, made, cl>>

ReadAgain ==
    /\ pc[Reader] = "done"
    /\ pc' = [pc EXCEPT ![Reader] = "idle"]
    /\ UNCHANGED <<files, created, marks, confirmed, age, lo, at, seen, made, cl>>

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
       ELSE /\ pc' = [pc EXCEPT ![w] = "idle"]      \* taken: a conflict
            /\ UNCHANGED <<files, created, made>>
    /\ UNCHANGED <<marks, confirmed, age, lo, at, seen, cl>>

\* The check after the link. A failed check leaves the file for the cleaner
\* and reports an unknown result: a writer never removes a file.
Check(w) ==
    /\ pc[w] = "linked"
    /\ pc' = [pc EXCEPT ![w] = IF InTime(w) /\ ~Marked(Block(at[w] + 1))
                                THEN "confirm" ELSE "idle"]
    /\ UNCHANGED <<files, created, marks, confirmed, age, lo, at, seen, made, cl>>

Confirm(w) ==
    /\ pc[w] = "confirm"
    /\ confirmed' = confirmed \cup {<<at[w] + 1, made[w]>>}
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<files, created, marks, age, lo, at, seen, made, cl>>

-----------------------------------------------------------------------------
(* The cleaner reads the newest number fresh, then later (it can pause)    *)
(* marks a block far enough behind, deletes files in marked blocks, and    *)
(* wipes a mark that is Wait old once its block holds no file.             *)

Deletable(b) == BlockSize * (b + 1) + Keep <= cl

Look ==
    /\ cl' = Newest
    /\ UNCHANGED <<files, created, marks, confirmed, pc, age, lo, at, seen, made>>

Mark ==
    /\ \E b \in Blocks :
        /\ Deletable(b) /\ ~Marked(b)
        /\ \E n \in Present : Block(n) = b     \* something to delete
        /\ marks' = [marks EXCEPT ![b] = 0]
    /\ UNCHANGED <<files, created, confirmed, pc, age, lo, at, seen, made, cl>>

Delete ==
    /\ \E n \in Present :
        /\ IF Break = "deleteFirst" THEN Deletable(Block(n)) ELSE Marked(Block(n))
        /\ files' = [files EXCEPT ![n] = NONE]
        \* The wait starts again at every delete in the block.
        /\ marks' = IF Marked(Block(n)) THEN [marks EXCEPT ![Block(n)] = 0] ELSE marks
    /\ UNCHANGED <<created, confirmed, pc, age, lo, at, seen, made, cl>>

Wipe ==
    /\ \E b \in Blocks :
        /\ Marked(b) /\ marks[b] >= Wait
        /\ \A n \in Present : Block(n) # b
        /\ marks' = [marks EXCEPT ![b] = NoMark]
    /\ UNCHANGED <<files, created, confirmed, pc, age, lo, at, seen, made, cl>>

\* Time passes: every process and every mark gets one step older.
Tick ==
    /\ age' = [p \in Procs |-> Older(age[p], Limit + 1)]
    /\ marks' = [b \in Blocks |-> IF ~Marked(b) THEN NoMark
                                   ELSE IF \E n \in Present : Block(n) = b THEN 0
                                   ELSE Older(marks[b], Wait)]
    /\ UNCHANGED <<files, created, confirmed, pc, lo, at, seen, made, cl>>

-----------------------------------------------------------------------------

Next ==
    \/ \E p \in Procs : Start(p) \/ Walk(p) \/ Trust(p)
    \/ ReadAgain
    \/ \E w \in Writers : Link(w) \/ Check(w) \/ Confirm(w)
    \/ Look \/ Mark \/ Delete \/ Wipe \/ Tick

Spec == Init /\ [][Next]_vars

\* Strays can be made again and again; one stray per name is enough to show
\* every way one goes wrong, and keeps the number of states finite.
\* The writers are alike: an order of steps with w1 and w2 swapped needs no
\* second check.
WriterSymmetry == Permutations(Writers)

OneStrayEach == \A n \in Numbers : created[n] <= 2

-----------------------------------------------------------------------------
(* Rules checked in every state. *)

\* No writer confirms a stray: every confirmed write is the first file ever
\* made under its name, so no two confirmed writes share a number.
NoStrayConfirmed == \A c \in confirmed : c[2] = 1

\* A finished read is fresh and real: not older than the newest write
\* confirmed when it began, and never a stray.
ReadIsFresh == pc[Reader] = "done" => /\ at[Reader] >= lo[Reader]
                                       /\ (at[Reader] = 0 \/ seen[Reader] = 1)

\* Cleanup never deletes the newest real file.
NewestKept == TopMade = 0 \/ files[TopMade] = 1

=============================================================================
