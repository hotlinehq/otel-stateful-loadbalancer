# otel-stateful-loadbalancer

![Senders route each routing key to its one owner in the stateful service, with the ring version on every request; a ring change goes through the store in four steps](architecture/stateful-loadbalancer.png)

OpenTelemetry Collector load balancing with one owner per routing key, safe across scaling.

Some receivers of telemetry keep state per key, such as latency percentiles per route and minute. They give right answers only when all data for one key reaches one instance, and never two at once. The Collector's `loadbalancing` exporter routes by key, but while the set of receivers changes, two receivers can get the same key. This project closes that gap. How and why: [docs/spec.md](docs/spec.md), checked with a model checker ([docs/tla/](docs/tla/README.md)).

Status: the design is agreed; the code is being built step by step ([docs/work-plan.md](docs/work-plan.md)). Built: the receiver guard and its `ring_guard` extension, for HTTP and gRPC servers, and the exporter for traces, metrics, logs and profiles over HTTP or gRPC, with `static` receivers and the `in_memory` store. Next: the Kubernetes store and receivers, then the proposer. Until the proposer is built, nothing opens a receiver behind `ring_guard`, so the exporter runs only against receivers without it.

## What is here

| Module | For |
|---|---|
| `github.com/hotlinehq/otel-stateful-loadbalancer` | The core: the ring, the store interface, and the guard a stateful service puts in front of its OTLP handler. Standard library only. |
| `.../exporter/statefulloadbalancingexporter` | The Collector exporter, `stateful_loadbalancing` in config. |
| `.../extension/ringguardextension` | The guard as a Collector extension, `ring_guard` in config, for each receiving Collector. |
| store adapters | Kubernetes first, each a plain module that the exporter uses inside. |

## In your own Collector build

Add the exporter (senders) and the extension (receivers) to your [Collector builder](https://opentelemetry.io/docs/collector/custom-collector/) config. Both are built against Collector v0.166.0:

```yaml
exporters:
  - gomod: github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter v0.0.0-<commit>
extensions:
  - gomod: github.com/hotlinehq/otel-stateful-loadbalancer/extension/ringguardextension v0.0.0-<commit>
```

Each receiving Collector turns the guard on in front of its OTLP receiver, for HTTP, gRPC or both; one guard serves both, as they are one receiver:

```yaml
extensions:
  ring_guard:
receivers:
  otlp:
    protocols:
      http:
        middlewares:
          - id: ring_guard
      grpc:
        middlewares:
          - id: ring_guard
service:
  extensions: [ring_guard]
```

## Sending

Every sender names how it reaches the receivers, where they are, where the ring is kept and the routing key; none of these has a default ([docs/decisions/exporter.md](docs/decisions/exporter.md), decisions 6 to 12). The queue is on disk, so a restart loses nothing. One exporter serves every pipeline that names it.

One sender with a fixed list of receivers:

```yaml
extensions:
  file_storage:
    directory: /var/lib/otelcol/queue
exporters:
  stateful_loadbalancing:
    protocol: http
    receivers:
      static: [http://receiver-0:4318, http://receiver-1:4318]
    store:
      in_memory: {}                        # one sender only
    routing_key:
      default: [service.instance.id, domain, route]
      traces: [trace_id]                   # optional: a signal's own key
    queue:
      storage: file_storage
service:
  extensions: [file_storage]
  pipelines:
    traces:  {receivers: [otlp], exporters: [stateful_loadbalancing]}
    metrics: {receivers: [otlp], exporters: [stateful_loadbalancing]}
    logs:    {receivers: [otlp], exporters: [stateful_loadbalancing]}
    profiles: {receivers: [otlp], exporters: [stateful_loadbalancing]}   # needs --feature-gates=service.profilesSupport
```

Over gRPC, the receivers are `host:port`, and `tls` is the Collector's usual client TLS settings (`insecure: true` for none), as upstream's OTLP exporter:

```yaml
    protocol: grpc
    receivers:
      static: [receiver-0:4317, receiver-1:4317]
    tls:
      insecure: true
```

`routing_key.default` is every signal's key; `traces`, `metrics`, `logs` or `profiles` gives that signal its own. Each name is looked up on the resource, then the scope, then the record; `trace_id`, `span.name`, `span.kind`, `log.severity`, `log.body` and `metric.name` are the record's own fields. `traces: [trace_id]` keeps each trace whole. Metrics are split per data point; a profile stays whole, and its key reads the profile's attributes. Profiles are still in development in the Collector: the pipeline needs its feature gate `service.profilesSupport`. Optional: `version_header` (default `x-ring-version`), `timeout` (5s), `compression` (`gzip` or `none`), `tls`.

## On Kubernetes (planned)

Several senders share the ring in a ConfigMap, and one of them at a time runs the proposer, under a Lease. This example does not run yet:

```yaml
exporters:
  stateful_loadbalancing:
    protocol: http
    receivers:
      kubernetes: {service: latency-receiver, port: 4318}   # the pods matching the service's selector
    store:
      kubernetes: {}                       # a ConfigMap and a Lease named after the exporter
    routing_key:
      default: [service.instance.id, domain, route]
    queue:
      storage: file_storage
```

Receivers: each pod a Collector (or your own service) with `ring_guard` in front of its OTLP receiver, as above.

The senders' service account needs, in their namespace: ConfigMaps and Leases (get, list, watch, create, update), Pods and Services (get, list, watch).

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
