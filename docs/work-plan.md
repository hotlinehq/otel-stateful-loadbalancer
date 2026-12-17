# Work plan

How to build what [spec.md](spec.md) describes, in small steps. Each step is one pull request, written test first, and must not start before the step above it is merged. Nothing here is built yet.

## Ground rules

- Go, the version the pinned Collector release needs. Collector and Contrib pinned to one release (v0.166.0 at the time of writing).
- No product names in code, config or headers.
- Every rule in the spec that code can break gets a test that names it in plain words.
- External input is untrusted: a header that is not a positive whole number is refused with 400.
- The core never imports Kubernetes. Only the Kubernetes adapter does.

## Layout

```
ring/        version, list, hash ring, floor, the change state machine (pure Go)
store/       the Adapter interface and an in-memory adapter for tests
store/kube/  the Kubernetes adapter
receiver/    HTTP middleware for receivers: floor, fence, acknowledge
exporter/    the Collector exporter
distro/      builder config for the Collector distribution
e2e/         fault tests with real processes
docs/
```

## Step 1: `ring` and `store` (pure logic)

Build:
- `ring.Ring`: built from a list of receiver addresses; `Owner(key) address`. Same result as the upstream `loadbalancing` exporter for the same list (crc32, 200 points per receiver), so a migration moves no keys.
- `store.Adapter` interface: read state (fresh read), watch state, compare-and-swap state, write "fenced at N" for one receiver, report which receivers are gone, run for proposer.
- `store.State`: `Current`, `Next` (0 = none), receiver lists for both, acknowledgements.
- The change state machine as pure functions over `State`: propose, acknowledge, commit.
- An in-memory adapter.

Tests:
- Owner is the same for the same list in any order; matches upstream for a fixed sample of keys.
- Commit is refused until every receiver of the current ring acknowledged or is gone.
- A second proposal while one is pending is refused.
- Two proposers: only one compare-and-swap wins.
- Versions only go up.

## Step 2: `receiver` guard and its Collector extension

The receiver needs plain HTTP only: no store, no Kubernetes (decisions 8 and 9 in [decisions/store.md](decisions/store.md)).

Build: `receiver.Guard` wrapping an `http.Handler` (core module, standard library only).
- On start: closed, floor 0, a new random start token. Not ready until opened.
- Data request: no version header, pass on (spec rule 6); closed or below the floor, 503; else pass on and raise the floor.
- Fence call (an empty request with the version header, also when the Collector unpacked it and its length is unknown): wait until the requests already let through have finished, raise the floor, then answer 200. While closed: with no token, raise the floor, stay closed, answer 200; with a token that is not the current one, refuse; with the current token, open.
- A closed receiver puts its start token in a reply header, so the proposer can open it.
- Every answer names the receiver's floor in the version header (store decision 24).
- The header names are configurable; the version header defaults to `x-ring-version`.

Build: a Collector extension (its own module) that offers the guard as an HTTP server middleware, so a Collector's OTLP receiver turns it on in YAML (`middlewares:` in `protocols: http:`). Added to `distro/manifest.yaml`.

Tests:
- Each line above.
- After a fence call is answered, no request with an older version is ever passed on (race test with many goroutines).
- An old start token never opens a receiver.
- The extension: a Collector with the OTLP receiver and the middleware refuses an old version and passes a current one.

## Step 3: `exporter`

Build: one Collector exporter for traces, metrics and logs, shared by every pipeline that names it ([decisions/exporter.md](decisions/exporter.md), decisions 6 to 12).
- Settings: `protocol` (`http`), `receivers.static`, `store.in_memory`, `routing_key` (a list of names, required; a map since step 3b), `version_header`, `timeout`, `compression`, `tls`, `queue.storage`.
- Splits a batch by routing key, one key per record (per data point for metrics), and sends each part over OTLP HTTP to its owner, with the ring's version.
- `in_memory` keeps its version in the queue's storage and takes the next one at each start, so a restart never goes below the receivers' floors.
- Retries forever; only the failed parts are retried.

Tests: each key reaches its one owner; 503 keeps the data and retries only that part; the disk queue survives a restart and goes to the new owners with the next version; one instance for all pipelines.

## Step 3a: gRPC

Build: `protocol: grpc` in the exporter (receivers as `host:port`, one connection each, the version in the call's metadata), and `ring_guard` for gRPC servers too: a unary interceptor sharing the guard's rules (`receiver.Guard`'s `Fence`, `Admit` and `ClosedToken`). A fence call is an export with nothing in it; a refusal is `Unavailable` (decision 10).

Tests: the guard over gRPC (closed until opened with the start token, floor, fence calls never reach the service, no version passes, a bad version is `InvalidArgument`); the exporter's delivery, retry and restart tests run over both protocols.

## Step 3b: profiles, and a routing key per signal

Build: profiles in the exporter, in their own pull request, as the Collector's profile interfaces are experimental (decision 7). A profile stays whole and is routed by its resource, scope and own attributes (decision 13); each part carries a table of only what its profiles point to; a batch that points outside its table is dropped, as retrying cannot fix it. `routing_key` becomes a map: `default`, and an optional list for `traces`, `metrics`, `logs` or `profiles` (decisions 14 and 15).

Tests: profiles reach their key's one owner over both protocols, whole, with tables that start empty and hold nothing for other owners; traces routed by `trace_id` while metrics use the default; the config refuses a missing default, an unknown signal and an empty list.

## Step 4: `store/storetest`, `store/kube`, Kubernetes receivers (built)

Steps 4 and 5 come in one pull request (store decision 15).

Build: the store promises as shared Ginkgo tests in their own module `store/storetest` (store decision 14). The Kubernetes adapter, a plain module the exporter uses inside (`store.kubernetes`): one ConfigMap for the state, written with compare-and-swap on the versions and the ConfigMap's `resourceVersion`; one Lease for the proposer role, both named after the exporter. `receivers.kubernetes`: the pods matching a service's selector; "gone" means the pod object is deleted. The ring holds each pod's name, and the address is looked up when sending (decision 11).

Tests: `store/storetest` against the in-memory store and, with `store/kube/kubetest` (our own fake Kubernetes API server for tests), against this adapter.

## Step 5: proposer (built)

Build: the proposer's rules in a core package (standard library only), run inside the exporter's one instance on the sender holding the proposer role. It watches the wanted receivers, sends every receiver a probe call every 2 seconds (store decisions 13 and 28), opens closed receivers with their start token after a fresh read, proposes when the wanted receivers change and are up, and commits once each old receiver has answered at the new version or is gone. The exporter then follows the store's ring as it changes. `dns` receivers came after (exporter decision 30).

Tests: with the in-memory adapter and fake receivers behind the real guard: scale up, scale down, proposer replaced mid-change finishes the change, a receiver restarted mid-change is opened at `next`.

## Step 6: `distro` and `e2e` (built)

Build: builder config (OTLP receiver, file storage, this exporter). Fault tests, as godog feature files in their own `e2e/` module (scaffold decision 10), with real processes and a file-backed or in-memory adapter:
- a sender frozen with SIGSTOP across a ring change, then resumed;
- the proposer killed between propose and commit;
- a receiver restarted mid-change;
- a sender killed with a full queue.

Each test counts lost calls (must be 0) and keys accepted by an older owner after a newer one (must be 0).

## Out of scope for now

Sender drain on removal, a setting that requires the header. Splitting batches before queueing came with the queue per shard (exporter decision 32). See the open points in the spec.
