------------------------------ MODULE FileChain ------------------------------
(*****************************************************************************)
(* A model of the file store's cleanup: can old change files be deleted     *)
(* while writers and readers run, with no writer ever confirming a write    *)
(* that no one will read, and no reader ever reading an old state?          *)
(*                                                                           *)
(* The store keeps one file per change, named by a count: 1, 2, 3, ...      *)
(* A writer that read file n makes file n+1 by exclusive create (link):     *)
(* the file system refuses the name if a file has it. Deleting a file frees *)
(* its name, so a writer that read n long ago and paused could make n+1     *)
(* again after n+1 was deleted: a stray file.                                *)
(*                                                                           *)
(* The fix modelled here: files are grouped in blocks of BlockSize           *)
(* numbers. Before deleting anything in a block, the cleaner creates that    *)
(* block's delete mark, and delete marks are never deleted. After its link,  *)
(* a writer looks for the delete mark of its new file's block: none means    *)
(* the name was never freed, so the write is real. A reader trusts the       *)
(* newest file it found only if neither its block nor the next file's        *)
(* block has a delete mark.                                                  *)
(*                                                                           *)
(* Each step is one call to the file system, done in one step by it.        *)
(* A process that takes no step for a while is paused; the checker tries   *)
(* every such order.                                                         *)
(*                                                                           *)
(* WORDS                                                                     *)
(*   link    give a finished file its final name, refused if it is taken.  *)
(*   stray   a file made under a name that was deleted before.             *)
(*   mark    a file that says "this block is being deleted"; a writer or   *)
(*           reader that sees it does not trust files in that block.       *)
(*   hint    a file holding a recent number, where a reader starts; it is  *)
(*           replaced without a check, so it may go back.                  *)
(*****************************************************************************)

EXTENDS Naturals, FiniteSets

\* Values given in the .cfg file:
\*   Writers    the processes that swap.
\*   MaxFile    the highest file number in the model.
\*   BlockSize  how many numbers share one delete mark.
\*   Keep       how many numbers past a block the newest file must be before
\*              the block may be deleted.
\*   Break      "none", or one rule left out on purpose:
\*                "noCheck"     a writer confirms right after its link;
\*                "deleteFirst" the cleaner deletes before it makes the delete mark;
\*                "parentCheck" the earlier draft: a writer confirms when the
\*                              file it read is still there, unchanged, and
\*                              readers check the file before the newest.
CONSTANTS Writers, MaxFile, BlockSize, Keep, Break

ASSUME Break \in {"none", "noCheck", "deleteFirst", "parentCheck"}

Numbers == 1..MaxFile
NONE == 0                     \* files[n] = NONE: no file has the name n.
Block(n) == (n - 1) \div BlockSize

VARIABLES
    files,      \* files[n]: NONE, or which creation of the name n this is
                \* (1 = the first, the real one; more = a stray).
    created,    \* created[n]: how many times the name n was made.
    marked,     \* the blocks that have a delete mark.
    hint,       \* the hint file's number (0: none yet).
    confirmed,  \* <<n, creation>> of every write a writer confirmed.
    wpc, wn, wseen, wmade,  \* each writer: step, number read, its creation, creation made
    rpc, rlo, rc, rseen, rprev, rprevSeen,  \* the reader
    cl          \* the cleaner's newest number, read fresh

vars == <<files, created, marked, hint, confirmed, wpc, wn, wseen, wmade,
          rpc, rlo, rc, rseen, rprev, rprevSeen, cl>>

Present == {n \in Numbers : files[n] # NONE}
Newest == IF Present = {} THEN 0 ELSE CHOOSE n \in Present : \A m \in Present : m <= n
EverMade == {n \in Numbers : created[n] > 0}
TopMade == IF EverMade = {} THEN 0 ELSE CHOOSE n \in EverMade : \A m \in EverMade : m <= n
NewestConfirmed == IF confirmed = {} THEN 0
                   ELSE CHOOSE c \in {x[1] : x \in confirmed} : \A x \in confirmed : x[1] <= c
Seen(n) == IF n = 0 THEN 0 ELSE files[n]
Before(n) == IF n = 0 THEN 0 ELSE n - 1

Init ==
    /\ files = [n \in Numbers |-> NONE]
    /\ created = [n \in Numbers |-> 0]
    /\ marked = {}
    /\ hint = 0
    /\ confirmed = {}
    /\ wpc = [w \in Writers |-> "idle"]
    /\ wn = [w \in Writers |-> 0]
    /\ wseen = [w \in Writers |-> 0]
    /\ wmade = [w \in Writers |-> 0]
    /\ rpc = "idle" /\ rlo = 0 /\ rc = 0 /\ rseen = 0 /\ rprev = 0 /\ rprevSeen = 0
    /\ cl = 0

-----------------------------------------------------------------------------
(* Writers. A writer may have read any file that existed at some moment, or *)
(* the empty folder: how stale it is does not matter, because the check    *)
(* after the link decides. That covers more than the real reading steps.   *)

WRead(w) ==
    /\ wpc[w] = "idle"
    /\ \E n \in Present \cup (IF Present = {} THEN {0} ELSE {}) :
        /\ n < MaxFile
        /\ wn' = [wn EXCEPT ![w] = n]
        /\ wseen' = [wseen EXCEPT ![w] = Seen(n)]
    /\ wpc' = [wpc EXCEPT ![w] = "read"]
    /\ UNCHANGED <<files, created, marked, hint, confirmed, wmade, rpc, rlo, rc, rseen, rprev, rprevSeen, cl>>

WLink(w) ==
    LET n == wn[w] + 1 IN
    /\ wpc[w] = "read"
    /\ IF files[n] = NONE
       THEN /\ files' = [files EXCEPT ![n] = created[n] + 1]
            /\ created' = [created EXCEPT ![n] = @ + 1]
            /\ wmade' = [wmade EXCEPT ![w] = created[n] + 1]
            /\ wpc' = [wpc EXCEPT ![w] = IF Break = "noCheck" THEN "confirm" ELSE "linked"]
       ELSE /\ wpc' = [wpc EXCEPT ![w] = "idle"]      \* taken: a conflict
            /\ UNCHANGED <<files, created, wmade>>
    /\ UNCHANGED <<marked, hint, confirmed, wn, wseen, rpc, rlo, rc, rseen, rprev, rprevSeen, cl>>

\* The check after the link.
WCheck(w) ==
    LET n == wn[w] + 1
        real == IF Break = "parentCheck"
                THEN Seen(wn[w]) = wseen[w]
                ELSE Block(n) \notin marked
    IN
    /\ wpc[w] = "linked"
    /\ IF real
       THEN /\ wpc' = [wpc EXCEPT ![w] = "confirm"]
            /\ UNCHANGED files
       ELSE \* maybe a stray: remove its own file, report an unknown result
            /\ files' = IF files[n] = wmade[w] THEN [files EXCEPT ![n] = NONE] ELSE files
            /\ wpc' = [wpc EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<created, marked, hint, confirmed, wn, wseen, wmade, rpc, rlo, rc, rseen, rprev, rprevSeen, cl>>

\* Confirm, then replace the hint without a check.
WConfirm(w) ==
    /\ wpc[w] = "confirm"
    /\ confirmed' = confirmed \cup {<<wn[w] + 1, wmade[w]>>}
    /\ hint' = wn[w] + 1
    /\ wpc' = [wpc EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<files, created, marked, wn, wseen, wmade, rpc, rlo, rc, rseen, rprev, rprevSeen, cl>>

-----------------------------------------------------------------------------
(* The reader: start at the hint (reading the file before it too), walk   *)
(* forward while the next name exists, then check before trusting. rlo is the newest confirmed write when the  *)
(* read began: a fresh read must not answer anything older.                *)

\* Only the earlier draft (parentCheck) reads the file before the start;
\* leaving it out otherwise keeps the model small.
RememberBefore(n) ==
    IF Break = "parentCheck"
    THEN rprev' = Before(n) /\ rprevSeen' = Seen(Before(n))
    ELSE UNCHANGED <<rprev, rprevSeen>>

\* One read per run: a read may begin in any state, so one is enough.
RStart ==
    /\ rpc = "idle"
    /\ rlo' = NewestConfirmed
    /\ rc' = hint /\ rseen' = Seen(hint)
    /\ RememberBefore(hint)
    /\ rpc' = "walk"
    /\ UNCHANGED <<files, created, marked, hint, confirmed, wpc, wn, wseen, wmade, cl>>

RWalk ==
    /\ rpc = "walk"
    /\ IF rc < MaxFile /\ files[rc + 1] # NONE
       THEN /\ IF Break = "parentCheck"
               THEN rprev' = rc /\ rprevSeen' = rseen
               ELSE UNCHANGED <<rprev, rprevSeen>>
            /\ rc' = rc + 1 /\ rseen' = files[rc + 1]
            /\ rpc' = "walk"
       ELSE /\ rpc' = "check"
            /\ UNCHANGED <<rc, rseen, rprev, rprevSeen>>
    /\ UNCHANGED <<files, created, marked, hint, confirmed, wpc, wn, wseen, wmade, rlo, cl>>

\* Trust rc as the newest, or start again from a listing of the folder.
RCheck ==
    LET ok == IF Break = "parentCheck"
              THEN rc = 0 \/ (rprev = rc - 1 /\ Seen(rprev) = rprevSeen /\ rseen # NONE)
              ELSE /\ (rc = 0 \/ (rseen # NONE /\ Block(rc) \notin marked))
                   /\ (rc = MaxFile \/ Block(rc + 1) \notin marked)
        start == IF Present = {} THEN 0 ELSE Newest
    IN
    /\ rpc = "check"
    /\ IF ok
       THEN /\ rpc' = "done"
            /\ UNCHANGED <<rc, rseen, rprev, rprevSeen>>
       ELSE /\ rc' = start /\ rseen' = Seen(start)
            /\ RememberBefore(start)
            /\ rpc' = "walk"
    /\ UNCHANGED <<files, created, marked, hint, confirmed, wpc, wn, wseen, wmade, rlo, cl>>

-----------------------------------------------------------------------------
(* The cleaner reads the newest number fresh, then later (it can pause)    *)
(* marks a block far enough behind, then deletes files in marked blocks.   *)

Deletable(b) == BlockSize * (b + 1) + Keep <= cl

CLook ==
    /\ cl' = Newest
    /\ UNCHANGED <<files, created, marked, hint, confirmed, wpc, wn, wseen, wmade, rpc, rlo, rc, rseen, rprev, rprevSeen>>

CMark ==
    /\ \E b \in {Block(n) : n \in Numbers} :
        /\ Deletable(b) /\ b \notin marked
        /\ marked' = marked \cup {b}
    /\ UNCHANGED <<files, created, hint, confirmed, wpc, wn, wseen, wmade, rpc, rlo, rc, rseen, rprev, rprevSeen, cl>>

CDelete ==
    /\ \E n \in Present :
        /\ IF Break = "deleteFirst" THEN Deletable(Block(n)) ELSE Block(n) \in marked
        \* The earlier draft relied on deleting the lowest file first.
        /\ Break = "parentCheck" => \A m \in Present : n <= m
        /\ files' = [files EXCEPT ![n] = NONE]
    /\ UNCHANGED <<created, marked, hint, confirmed, wpc, wn, wseen, wmade, rpc, rlo, rc, rseen, rprev, rprevSeen, cl>>

-----------------------------------------------------------------------------

Next ==
    \/ \E w \in Writers : WRead(w) \/ WLink(w) \/ WCheck(w) \/ WConfirm(w)
    \/ RStart \/ RWalk \/ RCheck
    \/ CLook \/ CMark \/ CDelete

Spec == Init /\ [][Next]_vars

\* Strays can be made again and again; one stray per name is enough to show
\* every way one goes wrong, and keeps the number of states finite.
OneStrayEach == \A n \in Numbers : created[n] <= 2

-----------------------------------------------------------------------------
(* Rules checked in every state. *)

\* No writer confirms a stray: every confirmed write is the first file ever
\* made under its name, so no two confirmed writes share a number.
NoStrayConfirmed == \A c \in confirmed : c[2] = 1

\* A finished read is fresh and real: not older than the newest write
\* confirmed when it began, and never a stray.
ReadIsFresh == rpc = "done" => /\ rc >= rlo
                                /\ (rc = 0 \/ rseen = 1)

\* Cleanup never deletes the newest real file.
NewestKept == TopMade = 0 \/ files[TopMade] = 1

=============================================================================
