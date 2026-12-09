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
- **Store**: one agreed place for the version, the list and the acknowledgements.
- **Adapter**: the piece that talks to the store. Kubernetes first (a ConfigMap and Leases); others can follow.
- **Fence**: to refuse everything older than a given version, so an old sender is recognised and turned away.
- **Floor**: the lowest version a receiver accepts.
- **Proposer**: the one process that starts a ring change, picked through the adapter (in Kubernetes: one sender holding a Lease, a small object that says "pod X holds this role until time T").

## Rules

1. Never lose data.
2. Never two owners for one routing key.
3. Ring changes are automatic.
4. OTLP over HTTP on every hop. No protocol of our own on the data path, only one extra header.
5. Generic names: nothing in the component, its config or its headers is tied to one product. The header is `ring-version` by default and its name is configurable.
6. A request without the header is accepted. That is the case of a single receiver with no balancer in front. With several receivers all traffic must go through the senders; the operator documentation must say so. A receiver setting to require the header can come later.

## Picture

```
Clients (send OTLP, keep their own retry queue)
   │
   ▼
Senders (StatefulSet, each with a disk queue)
   ring N built from the stored list
   every request carries "ring-version: N"
   │
   │ each routing key to its one owner
   ▼
Receivers (StatefulSet)
   refuse versions below their floor
   save, then answer 200

Store (Kubernetes adapter: ConfigMap + Leases)
   current = 8, receivers = [...]   read by senders and receivers
   next = 9, receivers = [...]      written by the proposer
   "fenced at 9" per receiver       written by each receiver
```

## Normal work

**Sender**
1. Receives OTLP, saves it to its disk queue, then answers 200. Queue full: answers 503 and the client keeps the data.
2. Takes a batch, splits it by routing key, finds each owner in the ring.
3. Sends each part with the version of the ring that picked its owner. Ring and header are bound per request, never mixed.
4. 200: done. Anything else: keep and retry, forever. A retry is routed again with the ring current at that moment.

**Receiver**
1. On start it reads the store (a fresh read, not a cached one) before accepting anything: floor = `next` if a change is pending, else `current`.
2. Request with a version below the floor: 503. Request with a higher version: accept and raise the floor. No header: accept.
3. Saves the data, then answers 200. Repeats are possible (a lost reply is retried), so the receiver must be able to drop them, for example by trace ID.

## Changing the ring, for example 8 to 9

1. **Propose.** The proposer sees that the wanted number of receivers changed. For a scale-up it waits until the new receivers are ready. It writes `next = 9` with the new list.
2. **Fence.** Every receiver in ring 8 sees `next = 9`, raises its floor to 9, and only then writes "fenced at 9" to the store. A receiver that is being removed fences, finishes its work, acknowledges and exits.
3. **Commit.** When every receiver of ring 8 has acknowledged, or is really gone, the proposer writes `current = 9`.
4. **Switch.** Each sender sees `current = 9`, builds ring 9 from the stored list and sends with `ring-version: 9`. Senders need no pause and no vote: until they switch they only get 503 and retry.

One change at a time. A change is never rolled back, only followed by the next one. Every store write is a compare-and-swap (a write that fails if someone changed the value in between), so two proposers cannot both win.

All keys pause from the first fence to the switch: a few seconds when all pods are healthy.

## Why it holds

- **One owner.** For a key that moves from `r-1` to `r-3`: `r-1` stops accepting version 8 before it acknowledges; the commit comes after all acknowledgements; senders use version 9 only after the commit. So `r-1`'s last accept is always before `r-3`'s first. This needs no clocks and no timeouts.
- **A slow or frozen sender** that wakes up still on version 8 is refused by every receiver of ring 8, because they all fenced before the commit.
- **Nothing lost.** A sender deletes only after a 200; a receiver answers 200 only after saving; a full sender answers 503 and the client keeps its data.
- **Same ring everywhere.** Senders build the ring only from the list stored with the version, never from what each of them observes.

One assumption: the adapter never reports a receiver as gone while it can still accept requests. In Kubernetes: "gone" means the pod object is deleted, not "not ready".

## Changes in senders

Senders own no keys, so these never change the ring.

- **Add:** the pod reads `current` and the list, builds the ring, then reports ready.
- **Restart:** it comes back with its disk, reads the store, and sends its queue.
- **Remove:** stop receiving, send the queue out, then exit. The stock Collector does not drain on shutdown; see open points.

## Changes in receivers

- **Restart, same name:** no ring change. Its keys wait in the senders' queues. It reads the store, then carries on.
- **Scale up or down:** the ring change above.

## Many changes at once

- **Sender restarts or joins mid-change:** it reads the store. Before the commit it sends version 8 and gets 503; after it, version 9. Safe either way.
- **Proposer dies mid-change:** the next proposer reads `next` and the acknowledgements from the store and finishes.
- **Receiver restarts mid-change:** on start it reads `next = 9`, fences and acknowledges.
- **Receiver frozen or cut off from the store:** it cannot acknowledge, so the change waits and data waits in the senders. Safe but stuck: raise an alert; deleting the pod unblocks it, because the new pod reads the store first.
- **Everything restarts:** data sits on sender disks and in client queues until pods are back and have read the store.

The cost is always time, never lost data or a second owner.

## Open points

1. **What triggers a change:** only a change of the wanted number of receivers, or also a receiver that is down. The spec assumes the number only: a crashed receiver returns under the same name and its keys wait.
2. **Whole-batch retries.** Upstream resends a whole batch when one part fails, so healthy keys get repeats while another receiver is down, and a long outage can fill the queue. Measure; consider splitting before queueing.
3. **Sender drain on removal.**
4. **HTTP/2 without TLS** between senders and receivers (Go falls back to HTTP/1.1 unless told otherwise).
5. **Scale-down order.** Kubernetes removes the pod before the ring changes, so its keys wait for a few seconds.

## Earlier design that failed

In an earlier draft the senders paused and voted, and receivers learned the version only from request headers. A sender that freezes, or loses the store but still reaches the receivers, then sends a moved key to its old owner, which accepts because it has not yet seen the new version: two owners. The model checker finds this in 8 steps (`tla/vote.cfg`). Closing it on the sender side needs trusted clocks, so the acknowledgement moved to the receivers.
