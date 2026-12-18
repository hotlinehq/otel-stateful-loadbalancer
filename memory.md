# Project memory

Decisions already made, so a new session does not dig through old threads and pull requests. Keep this a short index: one line per item, the detail in `docs/decisions/` or `docs/`.

## Where things live

- What it does and why it is safe: [docs/spec.md](docs/spec.md).
- The project's own words, each with a short definition and the words to avoid: [GLOSSARY.md](GLOSSARY.md). Check every new name against it, and add a word there in the same change that brings it in (Peter, 2026-12-09).
- The model check of the spec, and how to run it: [docs/tla/README.md](docs/tla/README.md). The trace check runs the real proposer, guards and store and has the model follow each run, on every pull request: `make tla-trace` ([docs/tla/trace/README.md](docs/tla/trace/README.md), scaffold decision 14). `make tla-break` runs the broken-on-purpose checks; `make tla-safety` the full run; `make tla-check CONFIG=<file>` one config. The `tla` workflow runs by hand only, one job per config, on our own Oracle ARM runner shared with the load tests (scaffold decision 15).
- The build order, one pull request per step: [docs/work-plan.md](docs/work-plan.md).
- Architecture: the README picture and the C4 model, [architecture/README.md](architecture/README.md). Update both when a part is added, removed or renamed.
- How to work and test: [CLAUDE.md](CLAUDE.md).
- Every test, new or changed, uses the SUT pattern: one `<area>SUT` struct per `Describe` or `Context`, with `for...` methods to build it and domain words to act and answer, never a shared value or a loose helper in the test body (Peter, 2026-12-14, after a Hotline pull request missed it). How: the [`sut-tests` skill](.claude/skills/sut-tests/SKILL.md).
- Tests run on synctest's fake clock: decorate the `Describe` with `onFakeClock()`, unless the test waits on the network, a system call or a lock (scaffold decision 8, Peter, 2026-12-18).
- Ask Peter every question with the decomplect skill, in its Interview shape (as CLAUDE.md describes): one numbered question per message, context, the pick and a tradeoff table. Never a multiple choice card (Peter, 2026-12-09).

## Decisions by topic

- Scaffold: modules, guardrails taken from Hotline, the outside build check, the image (Peter, 2026-12-09): [docs/decisions/scaffold.md](docs/decisions/scaffold.md).
- Store: where the change rules live, compare-and-swap by versions, fences, the ring's parity with upstream; the proposer probes every receiver every 2 seconds and fences only during a change (decision 28); S3 replaced Redis (decision 29); the `folder` store, a chain of numbered files with a boundary, model-checked and trace-checked (decision 30); S3 and Kubernetes behind small interfaces with fakes, our own Kubernetes lease (decision 31); a watch never misses its own process's write (decision 33): [docs/decisions/store.md](docs/decisions/store.md).
- Protocol: an `http` or `grpc` block, exactly one, holding the Collector's client settings (exporter decision 35, replacing decision 10's `protocol` key).
- Exporter: one component for every signal, its settings (`protocol`, `receivers`, `store`, `routing_key` map with `default` and per-signal lists, disk queue; profiles routed per profile) and how it builds keys: [docs/decisions/exporter.md](docs/decisions/exporter.md).
- End-to-end tests: godog feature files in their own `e2e/` module; every other test is Ginkgo (scaffold decision 10, Peter, 2026-12-13).
- Load test: `load/`, k6 with our own extension, fakes behind the real guard, runs on every push to main and builds on pull requests, profiles every line in one extra run: [docs/decisions/load-test.md](docs/decisions/load-test.md).
- Signing in to the receivers: an `http` or `grpc` block with the Collector's own client settings (auth, headers, tls, compression), refusing `endpoint`, `http.timeout` and fixed headers named as the ring's (exporter decision 35). Requirements talk: `receiver-auth/requirements.md` in the project files.
- Shards: a queue on disk per shard and signal, one owner per shard, `shards` (64) saved with the ring, refiled locally at a count change (exporter decision 32); the oldest record age gauge (decision 33). Requirements talk: `data-lag-telemetry/requirements.md` in the project files.
- Keeping parts and replaying them (Peter, 2026-12-18): `queue.retention` (default 0, off), replay on a new owner or start token, the sender's probe, the token in `x-ring-start`, replays marked `x-ring-call: replay` (exporter decisions 36 to 40); model checked in [docs/tla/replay/](docs/tla/replay/README.md). Not built yet. Requirements talk: `stateful-lb-replay/requirements.md` in the project files.

## Status

- Built: the scaffold; step 1 (ring, store rules, in-memory store); step 2 (receiver guard, `ring_guard`); step 3 (the exporter: one component; traces, metrics, logs, profiles; HTTP and gRPC, `ring_guard` on both; a routing key per signal); steps 4 and 5 (`store/storetest`, the Kubernetes store and receivers, the proposer, wired into the exporter).
- Built too: `dns` receivers (exporter decision 30); `dns_srv` and `file` receivers (decision 31); the `s3` store for any service that speaks S3's API, with no AWS SDK (store decision 29, replacing the `redis` store of decision 23); shard queues and the oldest record age gauge (decisions 32, 33); the `folder` store for one machine or NFS 4.1 (store decision 30; no start check of the file system, the mount rules are the operator's).
- The ring store must never lose a confirmed write: no repair of a store that went back (store decision 27). Requirements talk for S3: `stateful-lb-s3-store/requirements.md` in the project files.
- Built too: step 6, the fault tests in `e2e/` on every store (scaffold decision 18); small interfaces and fakes for the S3 and Kubernetes stores, and our own Kubernetes lease (store decision 31); releases, image tags and the Go module tags (scaffold decision 17, [docs/releasing.md](docs/releasing.md)).
- Next: release 0.1.0, once Peter says go. Open: cap the version a request may raise the floor to (code review of the scaffold; after 0.1.0, release Q4).
