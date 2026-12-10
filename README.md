# otel-stateful-loadbalancer

![Senders route each routing key to its one owner in the stateful service, with the ring version on every request; a ring change goes through the store in four steps](architecture/stateful-loadbalancer.png)

OpenTelemetry Collector load balancing with one owner per routing key, safe across scaling.

Some receivers of telemetry keep state per key, such as latency percentiles per route and minute. They give right answers only when all data for one key reaches one instance, and never two at once. The Collector's `loadbalancing` exporter routes by key, but while the set of receivers changes, two receivers can get the same key. This project closes that gap. How and why: [docs/spec.md](docs/spec.md), checked with a model checker ([docs/tla/](docs/tla/README.md)).

Status: the design is agreed; the code is being built step by step ([docs/work-plan.md](docs/work-plan.md)). Built: the receiver guard and its `ring_guard` extension, and the exporter. Next: the Kubernetes store (step 4) and the proposer (step 5); until then the exporter has no store to run with outside tests.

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

## On Kubernetes (planned until step 5)

The sending side needs the Kubernetes store and proposer of steps 4 and 5, so this example does not run yet; the settings are agreed ([docs/decisions/exporter.md](docs/decisions/exporter.md), [docs/decisions/store.md](docs/decisions/store.md), decisions 10 to 13).

Senders: a StatefulSet of Collectors, each with a queue on disk. One of them at a time also runs the proposer.

```yaml
extensions:
  file_storage:
    directory: /var/lib/otelcol/queue      # a volume per pod
  k8s_stateful_loadbalancer:
    name: latency-ring                     # names the ConfigMap and the Lease
    receivers:
      statefulset: latency                 # its replica count is the wanted number
      service: latency-receiver            # headless service: one address per pod
      port: 4318
receivers:
  otlp:
    protocols:
      http:
exporters:
  stateful_loadbalancing:
    store: k8s_stateful_loadbalancer
    routing_key: attributes
    routing_attributes: [integration, domain, route]
    queue:
      storage: file_storage
service:
  extensions: [file_storage, k8s_stateful_loadbalancer]
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [stateful_loadbalancing]
```

Receivers: the StatefulSet `latency`, each pod a Collector (or your own service) with `ring_guard` in front of its OTLP receiver, as above. A headless service gives each pod its address, such as `http://latency-1.latency-receiver.telemetry:4318`.

The senders' service account needs, in their namespace: ConfigMaps and Leases (get, list, watch, create, update), Pods (get, list, watch) and StatefulSets (get, list, watch).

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
