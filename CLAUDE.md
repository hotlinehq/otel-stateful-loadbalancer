# otel-stateful-loadbalancer

An OpenTelemetry Collector load balancer that keeps one owner per routing key, safe across scaling. Read [memory.md](memory.md) first: a short index of decisions and where the detail lives. The design is [docs/spec.md](docs/spec.md), checked with a model checker ([docs/tla/](docs/tla/README.md)); the build order is [docs/work-plan.md](docs/work-plan.md). Add new decisions to the matching file in `docs/decisions/`, and keep memory.md short.

## Working with Peter

- **Ask before building.** Describe each problem in plain words first, with the fix and its tests, and build only after Peter agrees. Research, plans and drafts of tests are fine without asking.
- **Ask one question at a time** with the decomplect skill, in its Interview shape, in a plain message, never a multiple choice card (Peter, 2026-12-09): numbered (Q1, Q2, ...), two to four sentences of context, the question, your pick with a reason, and a small tradeoff table (today's behaviour first, must rows first, 🟢 🟡 🔴 ?, a "Flips if" line for a close call). Record each answer in `docs/decisions/`, its "Flips if" as "Revisit if".
- **Plain words.** Short replies, simple sentences, no abbreviations or arrow chains. Define every term of jargon (fence, floor, ring version, proposer) when you use it. The project's words are in [GLOSSARY.md](GLOSSARY.md); keep it up to date.
- **Generic names only.** Nothing in code, config, headers or the image is tied to one product (spec rule 5). Decomplect decides every new or changed name before it is shown to Peter.
- **Question every type** before adding or keeping it: a wrapper that only carries values another type holds goes, and a name says what it is.
- **Interfaces belong to their caller** (Peter, 2026-12-10): a package that needs something declares its own small interface with only the methods it calls, and the implementation satisfies it without naming it. A package that provides something exports concrete types, not interfaces.
- **Ask before changing a contract**: the exported functions and types a module offers, a config key, a header.
- Metrics always go out over OTLP. Build on OpenTelemetry Collector Contrib; no vendor lock-in.
- Keep quota low: one thread at a time; do not watch CI unless Peter asks.

## Modules

- The core module (`ring`, `store`, `receiver`) uses only Go's standard library, so a stateful service can import it alone. `.github/scripts/check-core-imports.sh` enforces it.
- Each adapter is a plain Go module (`store/kube`, `store/s3`) plus a thin Collector extension around it; the exporter finds its store extension by name. Each Collector component is its own module, in a folder named like its package, as in contrib (`exporter/statefulloadbalancingexporter`).
- Every module's `go` line and every Collector module version match the one pinned release in `.github/scripts/collector.env`. Change it only with `.github/scripts/update-collector.sh`.
- New package arrows in the core go on the list in `.go-arch-lint.yml` only after Peter agrees.

## Tests first

1. Write a failing Ginkgo `It` that names the behaviour; for a rule of the spec, name the rule in plain words.
2. Run it and confirm it fails for the right reason.
3. Write the least code that passes, then refactor with the tests green.

- Ginkgo and Gomega. Each package has a `suite_test.go`.
- **Every test uses a SUT struct**: one `<area>SUT` per `Describe` or `Context`, built with `for...` methods, acting and answering in domain words. See the [`sut-tests` skill](.claude/skills/sut-tests/SKILL.md). Fuzz tests and plain tables are the exception.
- Tests never sleep: run them on synctest's fake clock (`onFakeClock()`, scaffold decision 8), and wait with `Eventually`. A flaky test is a bug: log it in [docs/flakes.md](docs/flakes.md) and fix it.
- Never change production code only so a test can reach it.

## Before every push

- `make test` (every module, with the race detector) and `make cover` (every function 100% covered).
- `make lint`. It needs golangci-lint v2.15 built with Go 1.27: `GOTOOLCHAIN=go1.27.5 go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0`. Never add a lint skip on your own; fix the cause, or ask Peter.
- `make ocb-check` when the exporter or its dependencies change: it builds an outside Collector with the standard builder.
- Run the decomplect skill on the changes and address its feedback.

## Before a pull request that changes Go code outside tests

- Run the [`code-reviewer` agent](.claude/agents/code-reviewer.md): an independent review in a fresh context. Fix or answer each finding, and say in the pull request what it found.
- Run `/security-review`. When the change touches how a request or the store is read (the version header, the receiver guard, an adapter), also run `/claude-security scan my branch`. The repository is public: the pull request says only how many findings each check reported and that they were fixed.
- Docs, diagrams and test-only changes skip both.

## GitHub Actions

Pin every action to an exact commit with its tag in a comment; Dependabot updates them.
