--------------------------- MODULE RingSwitchTrace ---------------------------
(*****************************************************************************)
(* Checks one trace of the real Go code against RingSwitch.tla.              *)
(*                                                                           *)
(* A trace is a log of one test run of the proposer, the receiver guards     *)
(* and the in-memory store (tracecheck/ in the Go code): one JSON line per   *)
(* step, with the step's name, its inputs, and the state the code shows      *)
(* after it. The checker reads the log and searches for a path through the   *)
(* model that takes the same steps and reaches the same state after each.    *)
(* If there is none, the code did something the model does not allow, and   *)
(* the checker names the first line it could not follow.                    *)
(*                                                                           *)
(* Line 1 is the start: its state must be the model's first state. Each     *)
(* later line is one step of the model, or a step that changes nothing the  *)
(* model keeps (such as reading a store that did not change).               *)
(*                                                                           *)
(* The log does not hold everything the model keeps: the requests and       *)
(* fence calls on the wire, the proposer's acknowledgements, what it last    *)
(* read. The checker fills those in by itself, any way that fits.           *)
(*****************************************************************************)
EXTENDS RingSwitch, Json, IOUtils, Sequences, TLC

\* The trace: the file named by the environment variable TRACE.
Trace == ndJsonDeserialize(IOEnv.TRACE)

\* l is the number of the next line to follow.
VARIABLE l

\* The one proposer of the test.
Q == CHOOSE q \in Proposers : TRUE

Line == Trace[l]

\* The set of the items of a list, for the queues the log writes as lists.
Items(list) == {list[i] : i \in DOMAIN list}

\* The state after a step is the state the code logged. The variables the log
\* does not hold are left to the checker.
Shows(s) ==
  /\ current = s.current /\ next = s.next
  /\ up = s.up /\ floor = s.floor /\ closed = s.closed
  /\ view = s.view /\ queue = [t \in T1 |-> Items(s.queue[t])]

ShowsAfter(s) ==
  /\ current' = s.current /\ next' = s.next
  /\ up' = s.up /\ floor' = s.floor /\ closed' = s.closed
  /\ view' = s.view /\ queue' = [t \in T1 |-> Items(s.queue[t])]

\* A step that changes nothing the model keeps.
Unchanged == UNCHANGED vars

(* ---------------- each kind of line, and the model step it is ------------ *)

Request == [t |-> Line.sender, c |-> Line.call, v |-> Line.version, d |-> Line.receiver]

\* A sender sends a request. The model works out the version and the receiver
\* from the sender's ring; they must be the ones the code used.
SendLine == Send(Line.sender, Line.call) /\ Request \in msgs'

SwitchLine == Switch(Line.sender)

\* A receiver handles a request, and lets it through or refuses it as the
\* model says.
HandleLine ==
  /\ Handle(Request)
  /\ Line.accepted = ~(closed[Request.d] \/ Request.v < floor[Request.d])

ReplyLine == GotReply([t |-> Line.sender, c |-> Line.call])

CrashLine == Crash(Line.receiver)
RestartLine == Restart(Line.receiver)

\* The proposer reads the store: a new read, or one that changes nothing.
ReadLine == ReadStore(Q) \/ (seen[Q] = <<current, next>> /\ Unchanged)

\* The proposer has a closed receiver's start token, and reads the store.
TokenLine ==
  \/ GetToken(Q, Line.receiver)
  \/ tok[Q][Line.receiver] = inc[Line.receiver] /\ ReadLine

\* The fence call the line names: Line.token is the receiver's start number,
\* 0 for none.
FenceMsg == [q |-> Q, d |-> Line.receiver, v |-> Line.version, t |-> Line.token]

\* The proposer sends a fence call; the same call already waiting on the wire
\* is the same message, so sending it again changes nothing.
FenceSentLine ==
  \/ FenceCall(Q, Line.receiver) /\ FenceMsg \in fmsgs'
  \/ OpenCall(Q, Line.receiver) /\ FenceMsg \in fmsgs'
  \/ FenceMsg \in fmsgs /\ Unchanged

\* The receiver handles that fence call.
FenceHandledLine == HandleFence(FenceMsg)

\* A fence call lost before it reached its receiver, or sent to one that is
\* down, changes nothing: the model leaves it out.
FenceLostLine == Unchanged

ProposeLine == Propose(Q)
CommitLine == Commit(Q)

Step ==
  CASE Line.step = "send"          -> SendLine
    [] Line.step = "switch"        -> SwitchLine
    [] Line.step = "handle"        -> HandleLine
    [] Line.step = "reply"         -> ReplyLine
    [] Line.step = "crash"         -> CrashLine
    [] Line.step = "restart"       -> RestartLine
    [] Line.step = "read"          -> ReadLine
    [] Line.step = "token"         -> TokenLine
    [] Line.step = "fence-sent"    -> FenceSentLine
    [] Line.step = "fence-handled" -> FenceHandledLine
    [] Line.step = "fence-lost"    -> FenceLostLine
    [] Line.step = "propose"       -> ProposeLine
    [] Line.step = "commit"        -> CommitLine

(* ------------------------------ the whole check -------------------------- *)

TraceInit == Init /\ l = 2 /\ Trace[1].step = "start" /\ Shows(Trace[1].state)

TraceNext ==
  /\ l <= Len(Trace)
  /\ Step
  /\ ShowsAfter(Line.state)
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
