# otel-stateful-loadbalancer

![Senders route each routing key to its one owner in the stateful service, with the ring version on every request; a ring change goes through the store in four steps](architecture/stateful-loadbalancer.png)

OpenTelemetry Collector load balancing with one owner per routing key, safe across scaling.

Some receivers of telemetry keep state per key, such as latency percentiles per route and minute. They give right answers only when all data for one key reaches one instance, and never two at once. The Collector's `loadbalancing` exporter routes by key, but while the set of receivers changes, two receivers can get the same key. This project closes that gap. How and why: [docs/spec.md](docs/spec.md), checked with a model checker ([docs/tla/](docs/tla/README.md)).

Status: the design is agreed; the code is being built step by step ([docs/work-plan.md](docs/work-plan.md)). The exporter exists but refuses to start until step 3.

## What is here

| Module | For |
|---|---|
| `github.com/hotlinehq/otel-stateful-loadbalancer` | The core: the ring, the store interface, and the guard a stateful service puts in front of its OTLP handler. Standard library only. |
| `.../exporter/statefulloadbalancingexporter` | The Collector exporter, `stateful_loadbalancing` in config. |
| `.../extension/ringguardextension` | The guard as a Collector extension, `ring_guard` in config, for each receiving Collector. |
| store adapters (step 4) | Kubernetes first, as a plain module plus a Collector extension each. |

## In your own Collector build

Add the exporter (senders) and the extension (receivers) to your [Collector builder](https://opentelemetry.io/docs/collector/custom-collector/) config. Both are built against Collector v0.166.0:

```yaml
exporters:
  - gomod: github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter v0.0.0-<commit>
extensions:
  - gomod: github.com/hotlinehq/otel-stateful-loadbalancer/extension/ringguardextension v0.0.0-<commit>
```

Each receiving Collector turns the guard on in front of its OTLP receiver:

```yaml
extensions:
  ring_guard:
receivers:
  otlp:
    protocols:
      http:
        middlewares:
          - id: ring_guard
service:
  extensions: [ring_guard]
```

## The image

`ghcr.io/hotlinehq/otelcol-contrib-stateful-loadbalancer:edge`, for amd64 and arm64: the stock OpenTelemetry Collector Contrib, same components and default config, plus this exporter and the `ring_guard` extension. Built from every change to main, signed with cosign, with an SBOM and build provenance. Each build's run page also keeps the SBOM as a CycloneDX file per platform, under Artifacts.

## Working on it

```
make test        # every module, with the race detector
make cover       # every function 100% covered
make lint        # golangci-lint and the repository's own checks
make ocb-check   # build an outside Collector with the builder
make contrib     # build the image's Collector for this machine
make tla-break   # the model checks that must find a broken rule
make tla-safety  # the model checks of the real algorithm (hours)
make tla-check CONFIG=break-blindWrite.cfg   # one model check
```

Rules for contributors, people and AI alike: [CLAUDE.md](CLAUDE.md).

## License

Apache 2.0.
