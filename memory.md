# Project memory

Decisions already made, so a new session does not dig through old threads and pull requests. Keep this a short index: one line per item, the detail in `docs/decisions/` or `docs/`.

## Where things live

- What it does and why it is safe: [docs/spec.md](docs/spec.md). Its words (sender, receiver, ring, fence, floor, proposer) are the glossary.
- The model check of the spec, and how to run it: [docs/tla/README.md](docs/tla/README.md). `make tla-break` runs the broken-on-purpose checks; `make tla-safety` the full run.
- The build order, one pull request per step: [docs/work-plan.md](docs/work-plan.md).
- How to work and test: [CLAUDE.md](CLAUDE.md).

## Decisions by topic

- Scaffold: modules, guardrails taken from Hotline, the outside build check, the image (Peter, 2026-12-09): [docs/decisions/scaffold.md](docs/decisions/scaffold.md).

## Status

- Built: the scaffold, with `ring.ParseVersion` (the version header) and a placeholder exporter that refuses to start.
- Next: work plan step 1, `ring` and `store`.
