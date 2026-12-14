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

## How calls travel

Plain OTLP, over HTTP or gRPC, as the exporter's `protocol` says. There is no protocol of our own, only two headers the receiver reads, and one it may read to tell the proposer's calls apart.

- **HTTP**: `POST` with a protobuf body (`Content-Type: application/x-protobuf`) to `/v1/traces`, `/v1/metrics`, `/v1/logs` or `/v1development/profiles`. A data call may be sent compressed with gzip.
- **gRPC**: the OTLP `Export` call of each signal. The headers travel as gRPC metadata, with names in small letters.

## The headers

| Header (default name) | On a call from the load balancer | On the receiver's answer |
|---|---|---|
| `x-ring-version` | Always. The version of the ring that picked this receiver as the owner. A whole number from 1 up, with no sign, spaces or leading zero. | The receiver's floor, on every answer: accepted, refused or bad, data call or fence call, and on calls without the header too. Left out only while the floor is 0, as a header carries no 0. The load balancer does not rely on it today; it is there so a later algorithm can. |
| `x-ring-start` | Only on the fence call that opens a receiver: the start token the receiver named. | The receiver's start token, on every answer while it is closed, calls without `x-ring-version` included. |
| `x-ring-call` | On the proposer's calls only: `probe` on a probe call, `fence` on a fence call and an opening call. Not on data calls. The guard does not read it today; a service or a log can use it to tell these calls apart. | Never. |

All three names can be changed (`version_header`, `start_token_header` and `call_kind_header`), and both sides must use the same names. A name starts with `x-`, has only letters, digits, `-`, `_` and `.`, doesn't end in `-bin`, and the names differ.

## The four kinds of call

1. **Data call**: telemetry, with `x-ring-version`. The load balancer sends it only to the receiver that owns its key in that ring.
2. **Probe call**: an empty body, without `x-ring-version`, sent like a fence call: over HTTP uncompressed (`Content-Encoding: identity`) to `/v1/traces`, over gRPC a traces export with nothing in it. The proposer sends one to each receiver every 2 seconds, to learn which are up and which are closed. The receiver passes it to the service, which takes an empty export as nothing, and names its floor and, while closed, its start token in the answer. It changes nothing.
3. **Fence call**: an empty body, with `x-ring-version`, and no start token, sent the same way. The proposer sends one, while a ring change is pending, to each receiver of the ring in use until it answers at the new version.
4. **Opening call**: a fence call that also carries `x-ring-start` with the receiver's current start token.

Any other call without `x-ring-version` doesn't come from the load balancer. The receiver passes it on as it is (spec rule 6).

Upgrade the receivers before the senders, or together. A guard from before probe calls never names its start token on a call it passes on, so a newer proposer never learns it and never opens that receiver (store decision 28).

## What the receiver answers

| Answer | HTTP | gRPC | When | Headers in the answer |
|---|---|---|---|---|
| Accepted | 200 | OK | A data call at or above the floor, once the data is saved. A fence call, once the floor is raised. | The floor; on a fence call, the start token while closed. |
| Refused, try again later | 503 | `Unavailable` | Closed; below the floor; an opening call with a wrong start token. | The floor; the start token while closed. |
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
12. **Stay reachable while closed.** The proposer must reach a closed receiver to open it. Don't take it out of service discovery while it is closed (for example, don't mark the pod not ready).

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

A load balancer pod still on ring 7 sends data to it:

```
POST /v1/logs              x-ring-version: 7                    (data)
503                        x-ring-version: 8                    (below the floor)
```
