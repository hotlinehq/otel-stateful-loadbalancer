# Architecture

Two pictures of the design in [../docs/spec.md](../docs/spec.md). Parts not built yet are drawn too; the C4 model marks each with its step in [../docs/work-plan.md](../docs/work-plan.md). When a change adds, removes or renames a part, update both.

- [stateful-loadbalancer.svg](stateful-loadbalancer.svg): the system at a glance, with [stateful-loadbalancer.png](stateful-loadbalancer.png) made from it for the main README. A hand-written SVG: senders, the stateful service with the ring_guard extension in each Collector, the store and its four kinds, service discovery, the four steps of a ring change, and replay to a new or restarted owner. Make the PNG again after a change by opening the SVG in a browser at 1800 by 1050 pixels and taking a screenshot at twice the size.
- [statefullb.c4](statefullb.c4): the same parts as a C4 model in [LikeC4](https://likec4.dev) format. C4 draws software at a few zoom levels. Its views are `index` (the system and what it talks to), `containers`, `sender` and `service` (the parts inside each), `request`, `ringChange`, `openReceiver` and `replay` (step by step), and `deployKube` (where it runs).

To see the C4 views, from the root of the repo:

```
pkill -f likec4
npx likec4@1.60.0 start architecture
```

Then open http://localhost:5173/view/index. Check the model after a change with `npx likec4@1.60.0 validate architecture`.
