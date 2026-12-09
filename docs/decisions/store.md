# Store decisions

Work plan step 1 (2026-12-09).

1. **The state and its change rules live in `store`, not `ring`.** The work plan's layout puts the change rules in `ring`, but they work on `store.State`, which names `ring.Version`; in `ring` the two packages would import each other. `store` may import `ring` (`.go-arch-lint.yml`), and `Propose` checks that a ring can be built from the new list.
2. **Compare-and-swap compares the versions, Current and Next** (proposed 2026-12-09, waiting for Peter's answer). Versions only go up, so the pair names each stored state and never comes back; no store-specific revision enters the core. An adapter whose store compares by its own revision (Kubernetes' resourceVersion) checks the versions itself before writing with it. Revisit if a store cannot compare and write as one step.
3. **Fences are not part of a Swap.** Each receiver writes its own "fenced at N" with `Fence`, which never lowers it; `Swap` writes only the ring fields. A proposer holding a stale copy can never erase a fence.
4. **The first ring is a change like any other**: from version 0, with no receivers to fence, so it commits right away.
5. **The ring places points exactly as upstream's loadbalancing exporter does** (contrib v0.166.0): crc32, 131,071 places, 200 points per receiver, ties broken by hash then name, a taken place tries the next ones, 10 in all. `ring/testdata/upstream-owners.txt` holds 525 owners picked by a verbatim copy of upstream's code, including a crowded ring where points collide and are left out; the test checks every one. A list must be non-empty with no empty or repeated names.
