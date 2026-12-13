# Trace check: the code against the model

The model check ([../README.md](../README.md)) shows the algorithm is safe. It does not show that the Go code does what the model does. The trace check does that, for the proposer, the receiver guard and the in-memory store.

Words:
- **Trace**: a log of one test run's steps, one JSON line per step, in the model's words. Not an OpenTelemetry trace.
- **Seed**: the number that picks every step of a run. The same seed takes the same steps, so a failure repeats exactly.
- **Follow**: the model checker (TLC) follows a trace when it finds a path through the model that takes the same steps and reaches, after each one, the state the code logged.

## How it works

1. The Go test in [`tracecheck/`](../../../tracecheck) runs the real `proposer.Proposer`, `receiver.Guard` and `store.Memory`, unchanged, in the model's world: senders `ta` and `tb` with calls `a` and `b`, receivers `c1` and `c3`, one proposer. The wanted receivers go from c1 to c1 and c3 and back, so the ring goes through versions 1, 2 and 3. Small test senders stand in for the exporter: each keeps its ring version and picks the owner with `ring.Owner`.
2. For each seed, a scheduler picks every step: a proposer round, a send, a ring switch, a request handled by a guard, a reply, a crash, a restart. Each seed also picks its own mix of faults (swarm testing): how many crashes, how often a fence call is lost, whether a down receiver is reported gone. After a number of steps the faults stop, and the run must then finish: ring 3 in use and both calls saved.
3. Each step is logged with the state the code shows after it: the store's versions, each guard's floor and whether it is closed, which receivers are up, each sender's ring version and queue. What the code keeps to itself, such as the proposer's acknowledgements or the requests on the wire, is left out; the checker fills it in any way that fits.
4. [`RingSwitchTrace.tla`](RingSwitchTrace.tla) reads one trace and checks that each line is a step of `RingSwitch.tla`, or a step that changes nothing the model keeps (such as a read of a store that did not change). If no path fits, the checker prints the first line it cannot follow.

The proposer makes its fence calls from several goroutines at once. Calls to different receivers can come in any order, so the test logs them in receiver order, which keeps each seed's trace the same every time.

## Broken on purpose

Five more runs use a fake that answers a fence call without raising the guard's floor (the model's `ackFirst`). The checker must refuse each of their traces. This shows the check can fail.

## The fence calls of the code

The code fences every receiver it knows every 2 seconds, at the version it read, so it learns which receivers are up (store decision 13). The model's usual fence call is narrower: only the receivers of the ring in use, only at the pending version, only until each answers. With `FenceAll = TRUE` the model lets a proposer fence any receiver at any time, at the version it read, and the trace check uses that. `fenceall-safety.cfg` checks the model's rules with it.

## Run it

```
make tla-trace              # seeds 1 to 200, as on every pull request
make tla-trace SEEDS=2000   # more, by hand
```

It needs Java and downloads `tla2tools.jar` and the TLA+ Community Modules (for the `Json` module) into `docs/tla/`. Each trace takes under a second; 200 take about a minute and a half on 4 cores.

## What it does not cover

- The exporter's routing and disk queue, HTTP, the Redis and Kubernetes stores, and the proposer role. The stores' compare-and-swap is checked by `store/storetest`.
- One proposer only. A proposer round is one step of the scheduler: other steps never come in the middle of a round.
- Only the orders the seeds happen to pick. The model check covers every order of the algorithm; this covers the code, on the orders it ran.
