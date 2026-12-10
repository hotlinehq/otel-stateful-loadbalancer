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
- The header names are configurable; the version header defaults to `ring-version`.

Build: a Collector extension (its own module) that offers the guard as an HTTP server middleware, so a Collector's OTLP receiver turns it on in YAML (`middlewares:` in `protocols: http:`). Added to `distro/manifest.yaml`.

Tests:
- Each line above.
- After a fence call is answered, no request with an older version is ever passed on (race test with many goroutines).
- An old start token never opens a receiver.
- The extension: a Collector with the OTLP receiver and the middleware refuses an old version and passes a current one.

## Step 3: `exporter`

Build: a Collector exporter for logs and traces.
- Settings: `store`, `routing_key`, `routing_attributes`, `version_header`, `timeout`, `compression`, `tls`, `queue.storage` ([decisions/exporter.md](decisions/exporter.md)).
- Splits a batch by routing key, one key per record, and sends each part over OTLP HTTP to its owner, with the version of the ring that picked the owner.
- On a new `Current`: swap ring and version together.
- Retries forever; a retry is routed again, and only the failed parts are retried.
- Persistent queue through the Collector's storage extension.

Tests:
- A part never carries a version other than the one of the ring that routed it (swap during send).
- 503 from a receiver keeps the data and retries; 200 removes it.
- After a switch, queued data goes to the new owner.

## Step 4: `store/kube` and `k8s_stateful_loadbalancer`

Build: the Kubernetes adapter, a plain module, and the extension `k8s_stateful_loadbalancer` around it (decisions 10 to 12 in [decisions/store.md](decisions/store.md)). One ConfigMap for the state, written with compare-and-swap on the versions and the ConfigMap's `resourceVersion`; one Lease for the proposer role. The proposer keeps fence answers itself, so there is no Lease per receiver. "Gone" means the pod object is deleted.

Tests: against `envtest` (a local Kubernetes API server for tests): the Step 1 adapter tests, run against this adapter.

## Step 5: proposer

Build: the proposer's rules in a core package (standard library only), run by `k8s_stateful_loadbalancer` on the sender holding the proposer Lease. It watches the receivers' StatefulSet, sends every receiver a fence call every 2 seconds (decision 13), opens closed receivers with their start token after a fresh read, proposes when the wanted receivers change and are up, and commits once each old receiver has answered at the new version or is gone.

Tests: with the in-memory adapter and fake receivers behind the real guard: scale up, scale down, proposer replaced mid-change finishes the change, a receiver restarted mid-change is opened at `next`.

## Step 6: `distro` and `e2e`

Build: builder config (OTLP receiver, file storage, this exporter). Fault tests with real processes and a file-backed or in-memory adapter:
- a sender frozen with SIGSTOP across a ring change, then resumed;
- the proposer killed between propose and commit;
- a receiver restarted mid-change;
- a sender killed with a full queue.

Each test counts lost calls (must be 0) and keys accepted by an older owner after a newer one (must be 0).

## Out of scope for now

Sender drain on removal, splitting batches before queueing, metrics signal, a setting that requires the header. See the open points in the spec.
