# Glossary

This project is an OpenTelemetry Collector load balancer that sends all data for one routing key to one receiver, and never to two at once, even while receivers are added or removed. Each word below has a short definition and the words to avoid for it. Use these words in code, config, docs and replies, and check every new name against this list. The design behind them: [docs/spec.md](docs/spec.md).

## Who is involved

**Client**:
A program that sends telemetry over OTLP to the senders and keeps its own retry queue.
_Avoid_: app, producer

**Sender**:
A Collector pod built from this repository's image. It receives OTLP, saves each part to its shard's queue on disk, and forwards it to the shard's owner.
_Avoid_: balancer, gateway, proxy, exporter (the exporter is the component inside the sender)

**Receiver**:
An instance of the stateful service behind the senders. It keeps state per routing key, so it must get all data for a key, and never share a key with another receiver.
_Avoid_: backend, target, endpoint, consumer, node

**Owner**:
The one receiver a ring maps a shard, and so each of its routing keys, to.
_Avoid_: leader, primary

**Proposer**:
The one process that starts and commits a ring change, chosen through the adapter. In Kubernetes: the sender named in the proposer Lease; in S3, the one named in the lease file; in a folder, the one that wrote the newest file of the `proposer` chain.
_Avoid_: leader, coordinator, controller

## Routing

**Routing key**:
The names whose values decide the owner, for example `[service.instance.id, domain, route]`: attributes of the resource, the scope or the record, or a record's own field such as `trace_id`. Set as `routing_key.default`, with an optional list of its own for each signal; it has no default value.
_Avoid_: hash key, partition key, shard key

**Shard**:
A fixed group of routing keys: crc32 of the key, modulo the shard count (`shards`, 64 by default). A key's shard never depends on the receivers. Each shard has one owner, and one queue on disk per signal in each sender. Like a Kafka partition.
_Avoid_: partition, bucket, slot

**Shard queue**:
One shard's queue of one signal on a sender's disk. A part stays in it until the shard's owner took it; one blocked owner holds up only its own shards.
_Avoid_: partition log

**Part**:
One piece of a batch in a shard queue: the batch's records of one shard and one signal.
_Avoid_: item (the code's word for it), message, chunk

**Retention**:
How long a sender keeps a part on its disk after the owner took it: `queue.retention`, 0 by default, which keeps nothing.
_Avoid_: TTL, history

**Kept part**:
A part the owner already took that is still on the sender's disk, for its retention.
_Avoid_: acknowledged part, log entry

**Replay**:
A sender sending a shard's kept parts again, oldest first and each marked `x-ring-call: replay`, before any new part of that shard. It happens when the shard's owner, or that owner's start token, is not the one it last finished a replay to, so a receiver that keeps its state in memory can rebuild it.
_Avoid_: resend (a part sent again because no 200 came), rehydrate, backfill

**Refile**:
Splitting every queued part again by a new shard count, before a ring with that count is used. It keeps each key's parts in the order they were queued; a refile that stopped is finished by its own count before the next one starts.
_Avoid_: reshard, rebalance, migrate

**Oldest record age**:
How long ago the oldest record waiting in a shard queue was made, by the record's own timestamp; 0 when the queue is empty. The metric `otelcol.statefulloadbalancer.oldest_record.age`.
_Avoid_: lag, latency, delay

**Ring**:
The rule that maps a shard to its owner: a consistent hash ring built from a list of receivers, the same as the upstream `loadbalancing` exporter's (crc32, 200 points per receiver), which maps the shard's number. Only senders use it.
_Avoid_: hash table, partition map, topology

**Point**:
One of the places a receiver takes on the ring. A key belongs to the first point at or after its own place.
_Avoid_: virtual node, token, slot

**Ring version**:
A number that names one ring and only goes up, stored with the ring's list of receivers, for example `8 = [r-0, r-1, r-2]`. Senders send it in the `x-ring-version` header.
_Avoid_: epoch, generation, term, revision (a revision is the store's own number for each write)

**Current**:
The version of the ring senders use now.
_Avoid_: active, live

**Next**:
The version of the ring being changed to, while a change is pending; 0 when none is.
_Avoid_: target, desired, proposed

## Changing the ring

**Ring change**:
Moving from ring N to ring N+1: propose, fence, commit, switch. One at a time, never rolled back.
_Avoid_: rebalance, migration, resharding

**Propose**:
The proposer writes Next = Current + 1 with the new list of receivers.
_Avoid_: prepare, plan

**Fence**:
A receiver raises its floor to a version and so refuses everything older.
_Avoid_: lock, freeze, drain

**Fence call**:
An empty OTLP request from the proposer to one receiver, carrying only the version header (and, to open a started receiver, its start token). The receiver fences, then answers 200; the 200 is its acknowledgement. Sent only while a ring change is pending, to the receivers of the ring in use.
_Avoid_: ping, control message, ack (on its own: say "answered the fence call")

**Probe call**:
An empty OTLP request from the proposer to one receiver without the version header, every 2 seconds. It changes nothing: the receiver passes it to the service and names its floor and, while closed, its start token, so the proposer learns which receivers are up and which need opening. Like a Kafka broker's heartbeat, but asked for by the proposer.
_Avoid_: ping, health check, heartbeat

**Call kind header**:
The header that marks a call's kind: `x-ring-call: probe` or `x-ring-call: fence` on the proposer's calls, `probe` on a sender's own probe call, and `replay` on a data call sent again. New data calls carry none. Guards do not read it; it lets a service or a log tell these calls apart.
_Avoid_: probe flag, marker

**Start token**:
A random value a receiver picks each time it starts. A started receiver is closed, refusing every request with a version header, until a fence call carrying its current token opens it. With a retention, senders also put it on data calls, so a call meant for an earlier start is refused, and learn it with their own probe calls. Like Kafka's broker epoch.
_Avoid_: session ID, nonce, epoch (that word is taken by the ring version)

**Closed**:
A receiver that started and was not opened yet: not ready, refusing every request with a version header.
_Avoid_: fenced (a fenced receiver still accepts new versions), paused

**Floor**:
The lowest ring version a receiver accepts. It only goes up.
_Avoid_: minimum version, watermark, threshold

**Commit**:
The proposer makes Next the Current, once every receiver of the current ring has answered its fence call or is gone.
_Avoid_: finish, apply, activate

**Switch**:
A sender sees the new Current and starts routing with that ring and its version, both together.
_Avoid_: cutover, flip, reload

**Gone**:
A receiver that can never accept a request again. Service discovery says which are gone, not the store. In Kubernetes: its pod object is deleted, not merely not ready. With `dns`, `dns_srv` or `file`: the last good lookup or read no longer lists it. A `static` receiver is never known to be gone.
_Avoid_: down, dead, unhealthy, removed

## Signing in

**Client block**:
The exporter's `http` or `grpc` setting: the Collector's own client settings for that protocol, the same for every receiver.
_Avoid_: protocol settings, otlp settings

**Auth extension**:
A Collector extension that adds credentials, such as a token, to every call the exporter makes, named in the client block's `auth.authenticator`. On a receiver, one checks them before `ring_guard` runs.
_Avoid_: authorizer, login

## Store

**Store**:
The one agreed place for the ring versions and their lists of receivers. Only the proposer writes it, senders read it, receivers never touch it. In Kubernetes: a ConfigMap and Leases. In S3: a JSON file and a lease file next to it, in a bucket.
_Avoid_: database, registry, config

**Service discovery**:
How the exporter learns which receivers exist and how to reach them: `static` (a fixed list), `kubernetes` (the pods of a service), `dns` (the addresses a name resolves to), `dns_srv` (the targets of a name's SRV records), `file` (the addresses a YAML file lists). It also says which receivers are gone. Set under `receivers` (Peter, 2026-12-10, Q32). Separate from the store, which holds only the ring.
_Avoid_: receiver source, resolver (upstream's word, mistaken for DNS)

**In-memory store**:
The store kept inside one sender, `store.in_memory`, for a single sender only. Its whole state, versions and receivers, is kept in the disk queue's storage, so a restart knows the ring its queue was routed with and never goes below the receivers' floors.
_Avoid_: none, local store

**Adapter**:
The piece that talks to one kind of store (in memory, Kubernetes, S3). Each part that uses a store declares the few store calls it needs; every adapter keeps the promises tested in `store/storetest`.
_Avoid_: backend, driver, provider, plugin

**Objects**:
The two or three calls an adapter's rules make of its service, read a copy with its tag and write only over that copy, so a fake in memory can stand in for the service in tests: `s3.Objects` (the real one is `s3.Service`, the fake `s3test.Objects`), and in Kubernetes one `kube.Object` per object (the real ones are `kube.ConfigMap` and `kube.Lease`, the fake `kubetest.Object`). A folder's is `chain.Folder`.
_Avoid_: client, backend, bucket (a bucket is S3's place, `s3.Bucket`)

**Conditional write**:
S3's way to make a compare-and-swap: a write with `If-Match: <ETag>` goes through only if the file is still that copy, and one with `If-None-Match: *` only if there is no file yet; otherwise the service answers 412 and writes nothing. The S3 store checks that a service honours both before its first write.
_Avoid_: optimistic write, precondition (S3's word for the header, not the idea)

**ETag**:
The tag an S3 service gives each stored copy of a file; it changes whenever the content changes. The S3 store reads it with the state and writes with it, and never shows it to the core for the state: the versions stay what a swap compares. For the lease file it is the lease's tag.
_Avoid_: revision, hash

**Lease**:
The one record that names who holds the proposer role, empty once the role was given up: `store.Lease`, read with a tag and written only over that copy. Every store holds the role through it with the same rule, `store.BecomeProposer` (store decision 32). In S3 it is the lease file, in Kubernetes the Lease object, in a folder the `proposer` chain.
_Avoid_: lock, election

**Tag**:
What changes on every write of the lease, so others see its holder is alive: the ETag in S3, the `resourceVersion` in Kubernetes, the newest file's number in a folder. Its value means nothing else.
_Avoid_: version (the ring has versions)

**Lease file**:
The S3 store's record of who holds the proposer role, next to the state as `<name>.proposer.json`: the holder's token and the time of the write, so each write differs. The holder rewrites it every 2 seconds; another sender takes the role once the file has not changed for 15 seconds, timed on its own clock.
_Avoid_: lock file, heartbeat

**Chain**:
The folder store's numbered files of one kind, `ring.1`, `ring.2`, ..., one per write. A file is made only under a free name, so two writers of the same number cannot both succeed; the newest is the highest name. The proposer role is a second chain, `proposer.N`.
_Avoid_: log, journal, sequence

**Boundary**:
In the folder store, the number up to which a chain's files may be deleted, kept as the highest empty file named `ring.boundary.B`. It only goes up. A write at or under it is a conflict, and a read trusts only a file above it.
_Avoid_: watermark, marker, fence (a fence is the guard's)

**Stray**:
A file made under a name that was already deleted, by a writer that paused while the chain moved on. The boundary check makes sure no stray is ever confirmed or read.
_Avoid_: zombie, ghost

**Signature**:
A keyed hash over a call to S3, made with the access key's secret (AWS's Signature Version 4), so the service knows who calls and that nothing changed on the way. The exporter signs each call itself, with no AWS SDK.
_Avoid_: SigV4 (spell it out), token

**Compare-and-swap**:
A write that happens only if the store still holds what the writer read; otherwise it fails and the writer reads again. Here "what it read" is the pair of versions, Current and Next.
_Avoid_: CAS (spell it out), optimistic lock, conditional update

**Round**:
One turn of the proposer: a probe call to each receiver that is due, the fence calls a pending change needs, opening the closed ones, then a commit or a proposal. One every 2 seconds, or at once after a round that wrote the store.
_Avoid_: tick, loop, heartbeat

**Wanted receivers**:
The receivers the ring should have, as service discovery lists them now. The proposer proposes them once each answers.
_Avoid_: desired, target, members

**Fresh read**:
A read from the store itself, never from a cache. The proposer makes one after it gets a start token and before it opens that receiver.
_Avoid_: sync, refresh

## Model check

**Model**:
The algorithm written in TLA+ (`docs/tla/RingSwitch.tla`), small enough for the model checker, TLC, to try every order of its steps.
_Avoid_: spec (that is `docs/spec.md`)

**Trace**:
The log of one test run of the real code: one JSON line per step, named as the model names it, with the state the code shows after it. The trace check has TLC follow each trace through the model. Not an OpenTelemetry trace; say "trace of a run" where both could be meant.
_Avoid_: event log, history

**Seed**:
The number that picks every step of one test run, so the same seed takes the same steps.
_Avoid_: random run

## Load test

**Line**:
One named measurement of the load test, such as `steady-logs-200` or `outage-stop`: a signal, a rate, a length and at most one fault.
_Avoid_: scenario, case, test

**Repeat**:
One run of a line. Each line runs three times, and every repeat is reported on its own, never averaged.
_Avoid_: iteration, sample

**Fake receiver**:
A small receiver the load test starts: the real ring guard in front of a handler that only counts the records it gets.
_Avoid_: mock, stub

**Answer time**:
How long a client waits from sending a call until the whole answer is in: k6's `http_req_duration`.
_Avoid_: latency, delay, lag

**Profile run**:
One more run of a line after its repeats, with Go's profile pages switched on, that saves where the sender spends processor time and hands out memory. Its numbers are left out of every table, since taking a profile slows the sender.
_Avoid_: profiling repeat, extra repeat

## Fault tests

**Fault test**:
A scenario in `e2e/` that breaks real sender or receiver processes on purpose (frozen, killed, restarted) and then checks the spec's two promises: every accepted record arrives, and no key reaches an older owner.
_Avoid_: chaos test, end-to-end test (it is one, but the word says nothing of the faults)

**Accepted record**:
A record a sender answered with success. It is on the sender's disk, and must arrive at a receiver even if the sender is killed, once it starts again.
_Avoid_: sent record, acknowledged record

## Unit tests

**Fake clock**:
The clock of Go's `testing/synctest`, which a test decorated with `onFakeClock()` runs on. Time moves on only once every goroutine of the test is waiting, so the test waits no real time and can check a time exactly.
_Avoid_: mock clock, manual clock, test clock

**Bubble**:
The group of goroutines one test runs on the fake clock: the test's own and every one it starts.
_Avoid_: sandbox, scope
