# Contract between the load balancer and a receiver

This page says what the load balancer sends to a receiver, and what a receiver must do in return. A receiver that keeps every rule below can never own a key at the same time as another receiver ([spec.md](spec.md), checked in [tla/](tla/README.md)).

You don't have to write these rules yourself. The guard does it for you: in a Collector, turn on the `ring_guard` extension (see the [README](../README.md)); in a Go service, put `receiver.Guard` in front of your OTLP handler. Everything below is what the guard does.

## Words

- **Load balancer**: the Collector pods with the `stateful_loadbalancing` exporter. They route each call to the receiver that owns its key.
- **Proposer**: the one load balancer pod that changes the ring. It is the only one that sends fence calls.
- **Receiver**: one instance of the stateful service behind the load balancer.
- **Ring version**: a number that names one ring (one list of receivers). It only goes up.
- **Floor**: the lowest ring version a receiver still accepts. It only goes up.
- **Fence call**: an empty call from the proposer that raises a receiver's floor.
- **Start token**: a random value the receiver makes itself each time it starts, and keeps only in memory. The proposer never makes one: it only reads the token from the receiver's answers and sends it back to open it. As the token did not exist before the start, no late call from before a restart can carry it.
- **Closed**: a receiver that just started. It refuses every call that has a version, until a fence call with its start token opens it.
- **Retention**: how long a load balancer pod keeps a call's data on its disk after the receiver answered 200 (`queue.retention`, 0 by default, which keeps nothing).
- **Replay**: data calls sent again, marked as such, so a receiver that restarted or is new to a shard can rebuild its state in memory. Only with a retention.

## How calls travel

Plain OTLP, over HTTP or gRPC, as the exporter's `protocol` says. There is no protocol of our own, only two headers the receiver reads, and one it may read to tell the proposer's calls apart.

- **HTTP**: `POST` with a protobuf body (`Content-Type: application/x-protobuf`) to `/v1/traces`, `/v1/metrics`, `/v1/logs` or `/v1development/profiles`. A data call may be sent compressed with gzip.
- **gRPC**: the OTLP `Export` call of each signal. The headers travel as gRPC metadata, with names in small letters.

## The headers

| Header (default name) | On a call from the load balancer | On the receiver's answer |
|---|---|---|
| `x-ring-version` | Always. The version of the ring that picked this receiver as the owner. A whole number from 1 up, with no sign, spaces or leading zero. | The receiver's floor, on every answer: accepted, refused or bad, data call or fence call, and on calls without the header too. Left out only while the floor is 0, as a header carries no 0. The load balancer does not rely on it today; it is there so a later algorithm can. |
| `x-ring-start` | On the fence call that opens a receiver: the start token the receiver named. With a retention, also on every data call and on the sender's own probe calls: the start token the sender knows for this receiver, or `0` before it knows one. | The receiver's start token, on every answer while it is closed, calls without `x-ring-version` included; and, open or closed, on every answer to a data call or a probe call that carried the header. A fence call's answer names it only while closed, as the proposer reads a named token there as "closed". |
| `x-ring-call` | `probe` on a probe call, `fence` on a fence call and an opening call, `replay` on a data call sent again. Not on new data calls. The guard does not read it; the service may, to tell a replay from new data. | Never. |

All three names can be changed (`version_header`, `start_token_header` and `call_kind_header`), and both sides must use the same names. A name starts with `x-`, has only letters, digits, `-`, `_` and `.`, doesn't end in `-bin`, and the names differ.

## The four kinds of call

1. **Data call**: telemetry, with `x-ring-version`. The load balancer sends it only to the receiver that owns its key in that ring. A replay is a data call too, marked `x-ring-call: replay`.
2. **Probe call**: an empty body, without `x-ring-version`, sent like a fence call: over HTTP uncompressed (`Content-Encoding: identity`) to `/v1/traces`, over gRPC a traces export with nothing in it. The proposer sends one to each receiver every 2 seconds, to learn which are up and which are closed. With a retention, every load balancer pod also sends one every 2 seconds to each receiver that owns a shard, carrying `x-ring-start`, to learn its start token. The receiver passes it to the service, which takes an empty export as nothing, and names its floor and, while closed or when the call carried `x-ring-start`, its start token in the answer. It changes nothing.
3. **Fence call**: an empty body, with `x-ring-version`, and no start token, sent the same way. The proposer sends one, while a ring change is pending, to each receiver of the ring in use until it answers at the new version.
4. **Opening call**: a fence call that also carries `x-ring-start` with the receiver's current start token.

Any other call without `x-ring-version` doesn't come from the load balancer. The receiver passes it on as it is (spec rule 6).

Upgrade the receivers before the senders, or together. A guard from before probe calls never names its start token on a call it passes on, so a newer proposer never learns it and never opens that receiver (store decision 28).

## What the receiver answers

| Answer | HTTP | gRPC | When | Headers in the answer |
|---|---|---|---|---|
| Accepted | 200 | OK | A data call at or above the floor, once the data is saved. A fence call, once the floor is raised. | The floor; the start token on a data call that carried one; on a fence call, the start token while closed. |
| Refused, try again later | 503 | `Unavailable` | Closed; below the floor; an opening call with a wrong start token; a data call that carries a start token other than the receiver's. | The floor; the start token while closed, or when the call carried one. |
| Bad call | 400 | `InvalidArgument` | `x-ring-version` sent twice, or not a whole number from 1 up. | The floor. |

The load balancer keeps every call it hasn't got a 200 for, and sends it again later, routed with the ring of that moment. A 503 loses nothing.

## What the receiver must hold

1. **Start closed, every time it starts.** Floor 0, a new random start token made by the receiver itself, and a 503 for every call with a version. Name the start token in every answer while closed, also on a call it passes to the service.
2. **Open only with the current start token.** An opening call with any other token gets a 503 and changes nothing. A fence call without a token raises the floor and leaves the receiver closed.
3. **Refuse anything below the floor.** A data call with a version below the floor gets a 503 and never reaches the service.
4. **Raise the floor, never lower it.** A data call or fence call at a higher version raises the floor to that version. Nothing lowers it.
5. **Finish what was let through before answering a fence call.** A fence call waits until every data call already let through has been saved, then raises the floor, then answers 200. So the old owner's last save always comes before the new owner's first.
6. **Never pass a fence call to the service.** It has no data. The receiver answers it itself.
7. **Answer 200 only after saving.** The load balancer deletes a call only after a 200.
8. **Drop repeats.** A lost answer makes the load balancer send the same data again, to the same owner. The service must handle that, for example by trace ID.
9. **One floor per receiver.** If a receiver listens on both HTTP and gRPC, one floor and one start token serve both.
10. **Name the floor in every answer.** Put the floor in the version header of every answer, once it is above 0, so the load balancer can always see how far the receiver has gone.
11. **Never read the ring store.** The receiver learns versions only from calls. It needs no store access and no Kubernetes rights.
12. **Refuse a data call that names another start token.** It was meant for an earlier start of this receiver: a 503 naming the receiver's own token tells the sender, which then replays before it sends anything new. A data call without the header passes as before.
13. **Stay reachable while closed.** The proposer must reach a closed receiver to open it. Don't take it out of service discovery while it is closed (for example, don't mark the pod not ready).

## Replays, with a retention

With `queue.retention` above 0, each load balancer pod keeps every data call's data on its disk for that long after the 200. Per shard (a fixed group of keys) it saves the receiver and start token it last finished a replay to. When the shard's owner, or that owner's start token, is not the saved one, it sends the shard's kept data again, oldest first, each call marked `x-ring-call: replay`, and sends nothing new of that shard before the replay ends. A receiver that restarted or got a new shard so gets back the last minutes of its keys, from every load balancer pod.

What the service does with a replay is its own choice. The guard passes the mark on untouched. A service that keeps counts in memory can rebuild them from replays. It must drop repeats, as rule 8 says, and should not count a replay into totals it already exported. To read the mark in a Collector, set `include_metadata: true` on its OTLP receiver. Gaps the load balancer accepts: a load balancer pod that is removed takes its kept data with it; a receiver down longer than the retention gets back only the retention; a change of the shard count deletes the kept data (exporter decision 41).

## What the load balancer promises in return

- A data call carries the version of the ring that picked its owner, never a newer or older one.
- A data call at a new version is sent only after every receiver of the old ring has answered a fence call at that version, or is gone.
- It opens a receiver at the version the ring store holds now, and only with the start token the receiver named after it started.
- The ring store keeps every write it confirmed (store decision 27 in [decisions/store.md](decisions/store.md)), so a version is never used twice for two different rings.

## Example over HTTP

The proposer finds a receiver that just started, and opens it at version 8:

```
POST /v1/traces            x-ring-version: 8                    (empty body)
200                        x-ring-version: 8, x-ring-start: Q2VK...   (floor 8, still closed, here is my token)

POST /v1/traces            x-ring-version: 8, x-ring-start: Q2VK...
200                        x-ring-version: 8                    (open, floor 8)
```

With a retention, a load balancer pod learns the token with its own probe call, then sends data with it:

```
POST /v1/traces            x-ring-call: probe, x-ring-start: 0  (empty body, no version)
200                        x-ring-version: 8, x-ring-start: Q2VK...

POST /v1/logs              x-ring-version: 8, x-ring-start: Q2VK...   (data)
200                        x-ring-version: 8, x-ring-start: Q2VK...
```

The receiver restarts with token `M9TB...`; the pod's next data call still names the old one and is refused, its next probe learns the new token, and it replays:

```
POST /v1/logs              x-ring-version: 8, x-ring-start: Q2VK...
503                        x-ring-version: 8, x-ring-start: M9TB...   (another start)

POST /v1/logs              x-ring-version: 8, x-ring-start: M9TB..., x-ring-call: replay
200                        x-ring-version: 8, x-ring-start: M9TB...
```

A load balancer pod still on ring 7 sends data to it:

```
POST /v1/logs              x-ring-version: 7                    (data)
503                        x-ring-version: 8                    (below the floor)
```
