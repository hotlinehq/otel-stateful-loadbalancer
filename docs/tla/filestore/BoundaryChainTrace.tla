-------------------------- MODULE BoundaryChainTrace --------------------------
(*****************************************************************************)
(* Checks one trace of the real Go code against BoundaryChain.tla.           *)
(*                                                                           *)
(* A trace is a log of one test run of the chain (store/folder/tracecheck in *)
(* the Go code): two writers, two cleaners and a reader on one folder in     *)
(* memory, one call to the folder at a time. Each line is one call (list,   *)
(* read, create, remove) or one answer to the caller, with the folder's     *)
(* files and boundary files after it. The checker searches for a path       *)
(* through the model that takes the same steps and reaches the same folder  *)
(* after each. If there is none, the code did something the model does not  *)
(* allow, and the checker names the first line it could not follow.        *)
(*                                                                           *)
(* The log does not hold what each process remembers (where its read is,    *)
(* the boundary it knows): the checker works those out from the model.      *)
(*****************************************************************************)
EXTENDS BoundaryChain, Json, IOUtils, Sequences

\* The trace: the file named by the environment variable TRACE.
Trace == ndJsonDeserialize(IOEnv.TRACE)

\* l is the number of the next line to follow.
VARIABLE l

Line == Trace[l]
Who == Line.who

\* The folder a line shows: each change file's creation, and the boundary
\* files.
Creation(s, n) ==
  LET is == {i \in DOMAIN s.files : s.files[i][1] = n}
  IN IF is = {} THEN NONE ELSE s.files[CHOOSE i \in is : TRUE][2]

Shows(s) ==
  /\ files = [n \in Numbers |-> Creation(s, n)]
  /\ bounds = {s.bounds[i] : i \in DOMAIN s.bounds}

ShowsAfter(s) ==
  /\ files' = [n \in Numbers |-> Creation(s, n)]
  /\ bounds' = {s.bounds[i] : i \in DOMAIN s.bounds}

(* ---------------- each kind of line, and the model step it is ------------ *)

\* A listing: a cleaner's look; a reader's or writer's start, or its look at
\* the boundary after a walk; a writer's check after its link.
ListLine ==
  IF Who \in Cleaners THEN Look(Who)
  ELSE Start(Who) \/ Trust(Who) \/ (Who \in Writers /\ Check(Who))

\* A read of the next name in a walk.
ReadLine == Walk(Who) /\ at[Who] + 1 = Line.n

\* A writer's link of the next name, or a cleaner's boundary file.
CreateLine ==
  IF Line.bound THEN Advance(Who) /\ cwant[Who] = Line.n
  ELSE Link(Who) /\ at[Who] + 1 = Line.n

\* A cleaner deletes a name it may delete. One already gone changes nothing.
RemoveLine ==
  /\ Who \in Cleaners
  /\ cpc[Who] = "delete"
  /\ IF Line.bound THEN Line.n < ctrim[Who] ELSE Line.n <= cknown[Who]
  /\ \/ Delete(Who) /\ cpc'[Who] = "delete"
     \/ /\ IF Line.bound THEN Line.n \notin bounds ELSE files[Line.n] = NONE
        /\ UNCHANGED vars

\* What a process tells its caller.
AnswerLine ==
  CASE Line.answer = "read"     -> ReadAgain /\ at[Reader] = Line.number
    [] Line.answer = "written"  -> Confirm(Who) /\ at[Who] + 1 = Line.number
    [] Line.answer = "conflict" -> pc[Who] = "idle" /\ UNCHANGED vars
    [] Line.answer = "cleaned"  -> Delete(Who) /\ cpc'[Who] = "idle"

Step ==
  CASE Line.call = "list"   -> ListLine
    [] Line.call = "read"   -> ReadLine
    [] Line.call = "create" -> CreateLine
    [] Line.call = "remove" -> RemoveLine
    [] Line.call = "answer" -> AnswerLine

(* ------------------------------ the whole check -------------------------- *)

TraceInit == Init /\ l = 2 /\ Trace[1].call = "start" /\ Shows(Trace[1])

TraceNext ==
  /\ l <= Len(Trace)
  /\ Step
  /\ ShowsAfter(Line)
  /\ l' = l + 1

TraceSpec == TraceInit /\ [][TraceNext]_<<vars, l>>

\* Checked once the checker is done: it followed every line. The longest path
\* it found has as many states as the trace has lines. Otherwise it prints the
\* first line it could not follow.
TraceAccepted ==
  LET followed == TLCGet("stats").diameter IN
  IF followed = Len(Trace) THEN TRUE
  ELSE Print(<<"the model cannot follow line", followed + 1, Trace[followed + 1]>>, FALSE)
==============================================================================
