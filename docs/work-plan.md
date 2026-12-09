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

## Step 2: `receiver` middleware

Build: `receiver.Guard` wrapping an `http.Handler`.
- On start: fresh read of the store, floor = `Next` if pending, else `Current`. Until that read succeeds, answer 503.
- Per request: no header, pass on; below floor, 503; else pass on and raise the floor.
- Watch: on a pending change raise the floor first, then write the acknowledgement.
- The header name is configurable, default `ring-version`.

Tests:
- Each line above.
- After the acknowledgement is written, no request with the old version is ever passed on (race test with many goroutines).
- Store unreachable at start: nothing is passed on.

## Step 3: `exporter`

Build: a Collector exporter for logs and traces.
- Config: routing attributes, adapter, header name, queue and retry settings as upstream.
- Splits a batch by routing key, sends each part over OTLP HTTP to its owner, with the version of the ring that picked the owner.
- On a new `Current`: swap ring and version together.
- Retries forever; a retry is routed again.
- Persistent queue through the Collector's storage extension.

Tests:
- A part never carries a version other than the one of the ring that routed it (swap during send).
- 503 from a receiver keeps the data and retries; 200 removes it.
- After a switch, queued data goes to the new owner.

## Step 4: `store/kube`

Build: the Kubernetes adapter. One ConfigMap for the state, one Lease per receiver for its acknowledgement, one Lease for the proposer role. "Gone" means the pod object is deleted.

Tests: against `envtest` (a local Kubernetes API server for tests): the Step 1 adapter tests, run against this adapter.

## Step 5: proposer

Build: the proposer loop in the exporter: holds the proposer Lease, watches the wanted number of receivers, waits for new receivers to be ready, proposes, commits.

Tests: with the in-memory adapter: scale up, scale down, proposer replaced mid-change finishes the change.

## Step 6: `distro` and `e2e`

Build: builder config (OTLP receiver, file storage, this exporter). Fault tests with real processes and a file-backed or in-memory adapter:
- a sender frozen with SIGSTOP across a ring change, then resumed;
- the proposer killed between propose and commit;
- a receiver restarted mid-change;
- a sender killed with a full queue.

Each test counts lost calls (must be 0) and keys accepted by an older owner after a newer one (must be 0).

## Out of scope for now

Sender drain on removal, splitting batches before queueing, metrics signal, a setting that requires the header. See the open points in the spec.
