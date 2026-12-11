# Scaffold decisions

Plan reviewed with Peter on 2026-12-09.

## Modules

1. **A core module, and each adapter as a plain Go module plus a thin Collector extension (Peter, 2026-12-09, Q1).** The receiver guard is imported by the stateful service, which is not a Collector, so the core (`ring`, `store`, `receiver`) uses only the standard library. Each store adapter (Kubernetes first, Redis or others later) is a plain Go module that the service and the extension both use, and a Collector extension around it that the exporter finds by name. Someone building their own Collector with the builder (`ocb`) lists the exporter and the adapter extensions they want; a Kubernetes user never downloads a Redis client. Our image holds every adapter. Revisit if the receiver guard moves out of this repository.
2. **Each Collector component is a module in a folder named like its package**, as in contrib (`exporter/statefulloadbalancingexporter`). The builder names each import after its folder, and a folder called `exporter` would clash with the Collector's own `exporter` package in the code it writes.
3. **One pinned Collector release** (`.github/scripts/collector.env`, v0.166.0 today). Every Collector module a module here names is at that release, and every `go` line equals the release's (go 1.26.0), so the exporter drops into anyone's build of that release without changing what the rest of it gets. `check-collector-pins.sh` enforces both; `update-collector.sh` moves everything at once. Test-only libraries are held to versions that keep the `go` line (Ginkgo v2.35.0, since v2.36.0 needs go 1.26.7).

## Guardrails taken from Hotline

Taken as they are: tests first with Ginkgo, Gomega and a SUT struct per test; Interview mode for questions; decomplect before every push; an independent code review agent and `/security-review` before a code pull request; golangci-lint v2.15 with Hotline's linters and `nolintlint`, and no new skips without Peter; package arrows checked by go-arch-lint; no `time.Sleep` in tests; every goroutine through a panic catcher; every function 100% covered; flaky tests logged and fixed; nightly fuzzing and mutation tests with Gremlins v0.7.0; actions pinned to commits with Dependabot; distroless non-root image with SBOM, provenance, cosign signature, smoke test and weekly clean-up of old `sha-` builds.

Changed:
- **Race detector on every pull request (Peter, 2026-12-09, Q2).** Hotline runs it nightly because it made its CI too slow. Here the code is small and its whole point is the order of parallel steps (fence, acknowledge, switch), so a race is the likeliest bug. Revisit if the race run takes over 10 minutes.
- The core's "standard library only" rule is a check of its own (`check-core-imports.sh`), on top of go-arch-lint.
- The session-start hook loads decomplect from `plugins/decomplect/skills/decomplect`, where the skill lives now.

Left out: the k6 load test, Mac signing, Gherkin and godog, the Hotline GitHub action in lint, and the diagram and lineage skills.

Added: a TLA+ check. The broken-on-purpose configs must each find two writers; the real algorithm's must pass.

- **The model check runs by hand only, one job per config (Peter, 2026-12-10).** It takes hours, so it never runs on a pull request or on a schedule. Each config in `docs/tla/` gets its own job, so GitHub runs them side by side on separate machines and one failure does not stop the others. Each job frees about 30 GB of preinstalled tools for the checker's states and saves its log. Revisit if a config needs more than 5 hours or more disk than one GitHub machine has.
- **The model is trimmed to fit in hours (Peter, 2026-12-10).** After the start token was added, `fence-safety.cfg` grew to an estimated 5 to 8 billion states, more than a day. Two trims bring it to 210 million, about an hour and a half on 4 cores: a fence answer reaches the proposer in the same step as the call is handled (safe because the proposer uses an answer only to decide whether to commit; a late answer looks like a slow proposer, a lost one only stops progress), and the call on the route that never moves is dropped (it can never have two writers). Revisit if the code starts to use a fence answer for anything but the commit.
- **`cas-safety.cfg` is trimmed further rather than moved to a paid or self-hosted machine (Peter, 2026-12-11).** It stopped at the 5 hour limit at about 785 million states, on the way to an estimated 3 to 4 billion. Three trims, each keeping every failure the model can show: the receiver that owns no key in any ring is dropped (it can never accept a call), the proposer reads the store when it gets a start token (so the old step that read it separately is gone), and the two senders with their calls are swapped by symmetry like the proposers. On a smaller model (versions up to 2) the states fell from 8.0 million to 0.69 million, 11.6 times fewer. Revisit if `cas-safety.cfg` still needs more than 5 hours on GitHub; then a bigger paid runner is next.

## Outside builds and the image

4. **Every pull request builds the smallest outside Collector** (`distro/ocb-check.yaml`) with the standard builder, without this repository's `go.work`, and checks that the exporter is in it and is reached by a config that uses it.
5. **The image is contrib's own list plus ours**, made by `update-collector.sh` from contrib's `manifest.yaml` and `config.yaml` at the pinned release, never edited by hand; CI fails when they differ. Contrib's OBI component is built from a source folder its own `scripts/prepare-obi.sh` makes, so the build checks out the releases repository at the same tag in `_upstream/` and runs that script there. The image starts with contrib's default config, so it behaves as stock contrib until the exporter is configured.
6. **Image name `ghcr.io/hotlinehq/otelcol-contrib-stateful-loadbalancer` (Peter, 2026-12-09, Q3)**: it says it is a whole contrib Collector with the stateful load balancer. Tags `edge` and `sha-<commit>` on every push to main; no release tags yet. Revisit if this repository never publishes anything else, so one name for repository and image is simpler.
7. **Each platform builds on its own native GitHub machine** (`ubuntu-24.04`, `ubuntu-24.04-arm`), side by side, with no emulation; the image only copies the two programs. The full contrib build takes long, so it runs on main only; pull requests run the outside build check instead.

## Tests

8. **Every test moves to Go's `testing/synctest` fake clock (Q35, Peter, 2026-12-10: "synctest everywhere").** Done in its own pull request from main. Until then the exporter tests run on real time, and a wait that can span a proposer round (2 seconds) waits as long as a ring change.
9. **Kubernetes tests run against our own fake API server, never a real one (Q38, Peter, 2026-12-10: "Our own fake REST server"; "pls do not spin up real server").** `store/kube/kubetest` answers over HTTPS only the calls this repository makes, refuses an update made from an old copy, keeps an object with finalizers until they are cleared, filters lists and watches by name and labels, and starts a watch with every matching object, as client-go's informers ask. Production code does not change for it: the exporter tests point their kubeconfig at it. This replaces envtest and controller-runtime, and the run of the shared store tests against a real server that Q36 had kept. Revisit if a client-go upgrade changes the watch protocol so the fake falls behind: then client-go's own fake client, with two test reactors, and a small change to the watches.
