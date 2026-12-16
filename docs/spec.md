# Spec: one owner per routing key, nothing lost, automatic ring changes

Status: agreed design, checked with a model checker (see [tla/README.md](tla/README.md)). Nothing is built yet. The work is split into steps in [work-plan.md](work-plan.md).

## What this is for

Some receivers of telemetry keep state per key. An example: a service that computes latency percentiles per route and per minute. Such a receiver only gives right answers when all data for one key reaches the same instance, and when no two instances ever handle the same key at the same time.

The OpenTelemetry Collector's `loadbalancing` exporter routes by key, but when the set of receivers changes, each Collector switches on its own. For a moment two receivers get the same key, and data in flight can be dropped. This project closes both gaps.

## Words used

- **Sender**: a Collector pod built from this repository. It receives OTLP and forwards it.
- **Receiver**: an instance of the stateful service behind the senders.
- **Routing key**: the attributes that decide the owner, for example integration + domain + route.
- **Ring**: the rule that maps a routing key to one receiver: a consistent hash ring, the same as in the upstream exporter (crc32, 200 points per receiver). Only senders use it.
- **Ring version**: a number that only goes up, stored together with the list of receivers, for example `8 = [r-0, r-1, r-2, r-3]`.
- **Store**: one agreed place for the version and the list. Only the proposer writes it; senders read it; receivers never touch it.
- **Adapter**: the piece that talks to the store. Kubernetes first (a ConfigMap and Leases); others can follow.
- **Fence**: to refuse everything older than a given version, so an old sender is recognised and turned away.
- **Fence call**: an empty OTLP request from the proposer to one receiver, with the version header. The receiver raises its floor, then answers 200; the 200 is its acknowledgement.
- **Probe call**: an empty OTLP request from the proposer to one receiver, without the version header, every 2 seconds. It changes nothing; the answer shows the receiver is up and, while it is closed, names its start token.
- **Start token**: a random value a receiver picks each time it starts. A started receiver is closed (it refuses every request with a version header) until a fence call with its current token opens it.
- **Floor**: the lowest version a receiver accepts.
- **Proposer**: the one process that starts a ring change, picked through the adapter (in Kubernetes: one sender holding a Lease, a small object that says "pod X holds this role until time T").

## Rules

1. Never lose data.
2. Never two owners for one routing key.
3. Ring changes are automatic.
4. OTLP over HTTP on every hop. No protocol of our own on the data path, only one extra header.
5. Generic names: nothing in the component, its config or its headers is tied to one product. The header is `x-ring-version` by default and its name is configurable.
6. A request without the header is accepted. That is the case of a single receiver with no balancer in front. With several receivers all traffic must go through the senders; the operator documentation must say so. A receiver setting to require the header can come later.

## Picture

```
Clients (send OTLP, keep their own retry queue)
   │
   ▼
Senders (StatefulSet, each with a disk queue)
   ring N built from the stored list
   every request carries "x-ring-version: N"
   │
   │ each routing key to its one owner
   ▼
Receivers (StatefulSet), plain HTTP only
   refuse versions below their floor
   save, then answer 200
   ▲
   │ fence calls: empty request, "x-ring-version: 9", answered 200
   │
Proposer (one sender, holds a Lease)

Store (Kubernetes adapter: ConfigMap + Leases)
   current = 8, receivers = [...]   read by senders
   next = 9, receivers = [...]      written by the proposer
```

## Normal work

**Sender**
1. Receives OTLP, splits it by the shard of each routing key, saves every part to its shard's disk queue, then answers 200. A shard's queue full: answers 503 and the client keeps the data.
2. Each shard's queue is sent oldest first to the shard's owner in the ring in use. A change of shard count refiles the queues first, keeping each key's older parts ahead of its newer ones (exporter decision 32).
3. Sends each part with the version of the ring that picked its owner. Ring and header are bound per request, never mixed.
4. 200: done. Anything else: keep and retry, forever. A retry goes to the owner in the ring current at that moment.

**Receiver**
1. On start it is closed: floor 0, a new start token, not ready. It refuses every request with a version header and puts its token in a reply header of every answer while closed. The proposer's next probe call gets the token; the proposer reads the store fresh, and sends a fence call with the version (`next` if a change is pending, else `current`) and the token. Only the current token opens it. The receiver never reads the store.
2. Request with a version below the floor: 503. Request with a higher version: accept and raise the floor. No header: accept, a probe call included. Fence call: wait until the requests already let through are saved, raise the floor, then answer 200. Every answer names its floor in the version header (store decision 24).
3. Saves the data, then answers 200. Repeats are possible (a lost reply is retried), so the receiver must be able to drop them, for example by trace ID.

## Changing the ring, for example 8 to 9

1. **Propose.** The proposer sees that the wanted number of receivers changed. For a scale-up it waits until the new receivers are ready. It writes `next = 9` with the new list.
2. **Fence.** The proposer sends every receiver in ring 8 a fence call with `x-ring-version: 9`. Each raises its floor to 9 and only then answers 200. A receiver that is being removed fences, finishes its work and exits. The proposer retries a fence call until it is answered.
3. **Commit.** When every receiver of ring 8 has answered, or is really gone, the proposer writes `current = 9`.
4. **Switch.** Each sender sees `current = 9`, builds ring 9 from the stored list and sends with `x-ring-version: 9`. Senders need no pause and no vote: until they switch they only get 503 and retry.

One change at a time. A change is never rolled back, only followed by the next one. Every store write is a compare-and-swap (a write that fails if someone changed the value in between), so two proposers cannot both win.

All keys pause from the first fence to the switch: a few seconds when all pods are healthy.

## Why it holds

- **One owner.** For a key that moves from `r-1` to `r-3`: `r-1` stops accepting version 8 before it answers the fence call; the commit comes after all acknowledgements; senders use version 9 only after the commit. So `r-1`'s last accept is always before `r-3`'s first. This needs no clocks and no timeouts.
- **A slow or frozen sender** that wakes up still on version 8 is refused by every receiver of ring 8, because they all fenced before the commit.
- **Nothing lost.** A sender deletes only after a 200; a receiver answers 200 only after saving; a full sender answers 503 and the client keeps its data.
- **Same ring everywhere.** Senders build the ring only from the list stored with the version, never from what each of them observes.

One assumption: the adapter never reports a receiver as gone while it can still accept requests. In Kubernetes: "gone" means the pod object is deleted, not "not ready". With DNS, DNS SRV or file service discovery, "gone" means the last good lookup or read no longer lists it (Peter, 2026-12-10): this trusts DNS to drop only receivers that have stopped, and a receiver that left DNS while still running, as a Kubernetes pod shutting down or not ready, can break the assumption ([decisions/exporter.md](decisions/exporter.md), decisions 30 and 31).

A second assumption: the store never loses a write it confirmed. A store that goes back lets the next change reuse a version with other receivers. So Kubernetes and an S3 bucket that keeps copies in several zones before it answers are allowed; a store that can confirm a write and lose it, such as Redis with failover or a bucket that fails over to a copy, is not (store decisions 27 and 29, and [tla/fencing.md](tla/fencing.md)).

## Changes in senders

Senders own no keys, so these never change the ring.

- **Add:** the pod reads `current` and the list, builds the ring, then reports ready.
- **Restart:** it comes back with its disk, reads the store, and sends its queue.
- **Remove:** stop receiving, send the queue out, then exit. The stock Collector does not drain on shutdown; see open points.

## Changes in receivers

- **Restart, same name:** no ring change. Its keys wait in the senders' queues. It starts closed and carries on once the proposer opens it with its start token.
- **Scale up or down:** the ring change above.

## Many changes at once

- **Sender restarts or joins mid-change:** it reads the store. Before the commit it sends version 8 and gets 503; after it, version 9. Safe either way.
- **Proposer dies mid-change:** the next proposer reads `next` from the store, sends the fence calls again, and finishes.
- **Frozen proposer wakes up:** its store writes fail the compare-and-swap. Its late fence calls only raise floors, and a late opening call carries an old start token, which no receiver accepts.
- **Receiver restarts mid-change:** it starts closed; the proposer opens it at `next = 9`.
- **Receiver frozen or cut off from the proposer:** it cannot answer, so the change waits and data waits in the senders. Safe but stuck: raise an alert; deleting the pod unblocks it, because the new pod starts closed.
- **Everything restarts:** data sits on sender disks and in client queues until the proposer has opened the receivers.

The cost is always time, never lost data or a second owner.

## Open points

1. **What triggers a change:** only a change of the wanted number of receivers, or also a receiver that is down. The spec assumes the number only: a crashed receiver returns under the same name and its keys wait.
2. **Whole-batch retries.** Closed by a queue per shard (exporter decision 32): a batch is split before it is queued, so a receiver that is down holds up only its own shards.
3. **Sender drain on removal.**
4. **HTTP/2 without TLS** between senders and receivers (Go falls back to HTTP/1.1 unless told otherwise).
5. **Scale-down order.** Kubernetes removes the pod before the ring changes, so its keys wait for a few seconds.

## Earlier design that failed

In an earlier draft the senders paused and voted, and receivers learned the version only from request headers. A sender that freezes, or loses the store but still reaches the receivers, then sends a moved key to its old owner, which accepts because it has not yet seen the new version: two owners. The model checker finds this in 8 steps (`tla/vote.cfg`). Closing it on the sender side needs trusted clocks, so the proposer now fences every receiver directly and waits for its answer.

A second draft had receivers read the store themselves (on start, and to fence). It was safe, but every receiver needed the store and Kubernetes rights. Fence calls with a start token keep the same guarantees with plain HTTP (decisions 8 and 9 in [decisions/store.md](decisions/store.md)).
