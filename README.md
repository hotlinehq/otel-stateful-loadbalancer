# otel-stateful-loadbalancer

![Senders route each routing key to its one owner in the stateful service, with the ring version on every request; a ring change goes through the store in four steps; the store is kept in one of four kinds, in_memory, kubernetes, s3 or folder; and service discovery says which receivers exist and which are gone](architecture/stateful-loadbalancer.png)

OpenTelemetry Collector load balancing with one owner per routing key, safe across scaling.

Some receivers of telemetry keep state per key, such as latency percentiles per route and minute. They give right answers only when all data for one key reaches one instance, and never two at once. The Collector's `loadbalancing` exporter routes by key, but while the set of receivers changes, two receivers can get the same key. This project closes that gap. How and why: [docs/spec.md](docs/spec.md), checked with a model checker ([docs/tla/](docs/tla/README.md)).

Status: the design is agreed; the code is being built step by step ([docs/work-plan.md](docs/work-plan.md)). Built: the receiver guard and its `ring_guard` extension, for HTTP and gRPC servers; the exporter for traces, metrics, logs and profiles over HTTP or gRPC, with `static`, `kubernetes`, `dns`, `dns_srv` or `file` service discovery and the `in_memory`, `kubernetes`, `s3` or `folder` store; the proposer, which changes the ring when the receivers change; and replay, which sends a new or restarted owner the data it got in the last `queue.retention`, so it can keep its state in memory. Next: the image's own fault tests (step 6).

## Contract with the receivers

What the load balancer sends a receiver (three headers, four kinds of call) and the rules a receiver must keep: [docs/receiver-contract.md](docs/receiver-contract.md). The `ring_guard` extension, or `receiver.Guard` in a Go service, keeps them for you.

## In your own Collector build

Add the exporter (senders) and the extension (receivers) to your [Collector builder](https://opentelemetry.io/docs/collector/custom-collector/) config. Both are built against Collector v0.166.0 and need Go 1.27.5 or newer:

```yaml
exporters:
  - gomod: github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter v0.1.0
extensions:
  - gomod: github.com/hotlinehq/otel-stateful-loadbalancer/extension/ringguardextension v0.1.0
```

Each receiving Collector turns the guard on in front of its OTLP receiver, for HTTP, gRPC or both; one guard serves both, as they are one receiver:

```yaml
extensions:
  ring_guard:
  bearertokenauth:                         # optional: callers must show this token
    token: ${env:RECEIVER_TOKEN}
receivers:
  otlp:
    protocols:
      http:
        auth:
          authenticator: bearertokenauth   # checked before ring_guard
        middlewares:
          - id: ring_guard
      grpc:
        tls:                               # bearertokenauth needs TLS over gRPC
          cert_file: /etc/tls/tls.crt
          key_file: /etc/tls/tls.key
        auth:
          authenticator: bearertokenauth
        middlewares:
          - id: ring_guard
service:
  extensions: [ring_guard, bearertokenauth]
```

## Sending

Every sender names how it reaches the receivers, where they are, where the ring is kept and the routing key; none of these has a default ([docs/decisions/exporter.md](docs/decisions/exporter.md), decisions 6 to 12). The queue is on disk, one per shard, so a restart loses nothing and a receiver that is down holds up only its own shards. One exporter serves every pipeline that names it.

### A complete config

Every setting, with the defaults of the optional ones:

```yaml
extensions:
  file_storage:
    directory: /var/lib/otelcol/queue
  bearertokenauth:                         # optional: the token the receivers check
    token: ${env:RECEIVER_TOKEN}
exporters:
  stateful_loadbalancing:
    http:                                  # or grpc: exactly one, the Collector's client settings
      auth:
        authenticator: bearertokenauth     # optional: on data, probe and fence calls
      tls:
        insecure: true                     # plain http, or grpc without TLS
      compression: gzip                    # the default; any kind the Collector offers
    receivers:                             # exactly one kind, see below
      kubernetes: {service: latency-receiver, port: 4318}
    store:                                 # exactly one kind, see below; the others stay commented out
      kubernetes:                          # many senders: a ConfigMap and a Lease
        namespace: telemetry               # optional; default: the sender's own
      # in_memory: {}                      # one sender only: the ring on disk
      # s3:                                # many senders: a JSON file in a bucket
      #   bucket: ring-store               # required
      #   file_path: rings/team-a/latency.json  # required; one per deployment
      #   region: eu-central-1             # required; auto for Cloudflare R2
      #   endpoint: https://minio.storage:9000  # optional; empty is AWS
      #   force_path_style: true           # optional; MinIO needs it
      #   access_key_id: ${env:S3_ACCESS_KEY_ID}  # optional; both or neither: neither is the pod's AWS role
      #   secret_access_key: ${file:/var/run/secrets/s3/secret}  # optional; ${env:...} works too
      # folder:                            # senders on one machine, or sharing Amazon EFS
      #   path: /var/lib/rings/latency     # required; an existing folder, one ring each
    routing_key:
      default: [service.instance.id, domain, route]
      traces: [trace_id]                   # optional: a signal's own key
    queue:
      storage: file_storage                # the queue lives on disk
      shard_size_mib: 128                  # the most one shard's queue holds
      retention: 0s                        # keep delivered data this long, to replay it; 0 keeps none
    shards: 64                             # groups of keys; each has one owner
    version_header: x-ring-version         # as the receivers' ring_guard names it
    start_token_header: x-ring-start       # as the receivers' ring_guard names it
    call_kind_header: x-ring-call          # marks probe and fence calls
    timeout: 5s                            # one request to a receiver
service:
  extensions: [file_storage, bearertokenauth]
  telemetry:                               # the balancer's own metrics, here to Grafana Cloud
    resource:
      attributes:
        - {name: service.name, value: stateful-loadbalancer}
        - {name: service.instance.id, value: sender-0}
    metrics:
      level: detailed                      # the most detail the Collector reports
      readers:
        - periodic:
            interval: 10000                # milliseconds
            exporter:
              otlp:
                protocol: http/protobuf
                endpoint: <grafana otlp gateway>/otlp/v1/metrics
                headers:
                  - name: Authorization
                    value: "Basic base64(<stack instance id>:<access policy token>)"
  pipelines:
    traces:  {receivers: [otlp], exporters: [stateful_loadbalancing]}
    metrics: {receivers: [otlp], exporters: [stateful_loadbalancing]}
    logs:    {receivers: [otlp], exporters: [stateful_loadbalancing]}
    profiles: {receivers: [otlp], exporters: [stateful_loadbalancing]}   # needs --feature-gates=service.profilesSupport
```

The Grafana user name is the stack's instance id (on the stack's OTLP page), not its Prometheus id: with the Prometheus id, every export is refused. `grpc` takes receivers as `host:port`; `http` takes a URL. Retries go on until the data is delivered.

### Signing in to the receivers

The `http` or `grpc` block is the Collector's own client settings, as upstream's OTLP exporters take them: `auth`, `headers`, `tls`, `compression`, `keepalive`, `middlewares` and the rest. Upstream's `loadbalancing` exporter takes the same ones under `protocol.otlp`, for gRPC only. Every receiver gets the same settings, so they all need the same way to sign in and the same credentials: any shard can move to any receiver. Auth wraps the whole connection, so data, probe calls and fence calls all carry the credentials, and a receiver whose auth check runs before its `ring_guard` can be opened.

The configs above show it with a bearer token: `bearertokenauth` adds the token to every call on the sender and checks it on each receiver, before `ring_guard`, so a call without it never reaches the guard. With `basicauth` or `oauth2client`, only the extension's block changes. Over gRPC, `bearertokenauth` needs TLS on both sides; with `kubernetes` receivers, set `address: dns`, so each receiver's certificate can name its pod.

These settings of the block are refused, as the exporter sets them itself: `endpoint`, `grpc.authority` and a fixed `Host` header (the receivers list decides each call's address), `http.timeout` (use `timeout` at the top, for both protocols), and a fixed header named as `version_header`, `start_token_header` or `call_kind_header`. An authenticator that asks for TLS, as `bearertokenauth` does over gRPC, does not start with `insecure: true`. Whoever can write the store can already choose where data goes with `static`, `file`, `dns` or `dns_srv` receivers; with auth set, those calls carry the credentials too, so guard the store as you guard the token. ([docs/decisions/exporter.md](docs/decisions/exporter.md), decision 35.)

### Shards and their queues

Each routing key belongs to one of `shards` shards (crc32 of the key, modulo the count), and the ring gives each shard one owner, so a ring change moves whole shards. A batch is split by shard and saved, every part in its shard's queue on disk, before the client gets 200; a shard whose queue would go over `queue.shard_size_mib` refuses the batch with an error the client retries. Each shard's queue is sent oldest first to its owner, so a key's records arrive in order ([docs/decisions/exporter.md](docs/decisions/exporter.md), decision 32).

With `queue.retention` above 0, such as `10m`, a sender keeps each part on disk that long after its owner took it. When a shard's owner restarts, or a shard moves to a new owner, it sends the shard's kept parts again, oldest first, marked `x-ring-call: replay`, before anything new, so a receiver that keeps its state in memory can rebuild it. It learns a restart from a probe call it sends each owner every 2 seconds, and puts the owner's start token on each data call. Kept parts never block new data: at a shard's limit the oldest go first. A change of `shards` deletes them. To go back to a release without retention, first set `retention: 0s` and let the queues drain: that release never deletes kept parts, so they would fill each shard's queue. See [the receiver contract](docs/receiver-contract.md) and decisions 36 to 41.

The shard count is kept in the store with the ring. Changing `shards` is a ring change: the sender splits its queued data again by the new count before it sends by it. Keys move once when switching from upstream's `loadbalancing` exporter, which places keys, not shards. For the same reason, stop every sender of a build before shards before the first sender of this build starts: an older sender would read the new ring and place keys on its own.

### Telemetry

`otelcol.statefulloadbalancer.oldest_record.age` (seconds) says how old the oldest record waiting in each shard's queue is, by the record's own timestamp, so data piling up for a receiver shows at once (decision 33). It has one point per shard of each signal, with the attributes `server.address` and `server.port` of the shard's owner, `otelcol.signal` and `statefulloadbalancer.shard`, and is 0 for an empty queue. It goes out with the Collector's own metrics (`service.telemetry.metrics`). Details: [documentation.md](exporter/statefulloadbalancingexporter/documentation.md).

### Service discovery

`receivers` says which receivers exist, how to reach each one, and which are gone for good: a gone receiver leaves the ring without being asked to stop first. Set exactly one kind.

**`static`**: a fixed list, for a few receivers that rarely change.

```yaml
receivers:
  static: [http://receiver-0:4318, http://receiver-1:4318]   # grpc: [receiver-0:4317, receiver-1:4317]
```

A static receiver is never known to be gone, so one taken off the list must still answer once at the new ring version before the change completes.

**`kubernetes`**: the pods a service's selector picks. The best choice inside a cluster.

```yaml
receivers:
  kubernetes:
    service: latency-receiver              # or name.namespace; default: the sender's namespace
    port: 4318
    address: ip                            # ip (the pod's IP) or dns (pod.service.namespace, needs a headless service)
```

The ring holds each pod's name, so a restarted pod keeps its keys. A pod is gone once its pod object is deleted or it has finished (Failed or Succeeded, as an evicted pod); a pod being deleted leaves the ring first.

**`dns`**: the addresses a name resolves to, for receivers outside Kubernetes.

```yaml
receivers:
  dns:
    hostname: receivers.example.internal
    port: 4318
    interval: 5s                           # how often it looks up
    timeout: 1s                            # how long a lookup may take
```

The ring holds each address as `host:port`. One the last good lookup no longer lists is gone at once; a failed or empty lookup keeps the last list. Use a name that returns all its addresses in every answer: a DNS service that returns only some of them, such as AWS Route 53's multivalue answers (at most 8), makes the others look gone.

**`dns_srv`**: the targets of a name's SRV records, each with its own port.

```yaml
receivers:
  dns_srv:
    name: _otlp._tcp.receivers.example.internal
    interval: 5s
    timeout: 1s
```

The ring holds each target's host name and port, looked up when sending, so a receiver that restarts at a new IP keeps its keys. Records that list a target with an underscore, or port 0, fail the lookup. Gone and failed lookups work as for `dns`.

**`file`**: the addresses a YAML file lists, read every `interval`.

```yaml
receivers:
  file:
    path: /etc/otel/receivers.yaml
    interval: 5s
```

The file lists addresses as `static` takes them, and must end with `...` on its own line, so a file read while half written is refused and the last list stays:

```yaml
receivers:
  - http://10.0.0.1:4318
  - http://10.0.0.2:4318
...
```

With `dns`, `dns_srv` and `file`, a receiver that leaves the list while it still runs counts as gone, so a key can have two owners for a while: take a receiver out only once it has stopped accepting. A Kubernetes headless service behind `dns` needs `publishNotReadyAddresses: true`, or a pod that is briefly not ready leaves DNS; `kubernetes` service discovery has neither gap.

### Store

`store` says where the ring is kept. Set exactly one kind; [the complete config](#a-complete-config) shows each with all its settings.

**`in_memory`**: one sender only. It keeps the ring on disk, in the queue's storage, so a restart knows the ring its queue was routed with.

**`kubernetes`**: any number of senders share the ring in a ConfigMap, and one of them at a time changes it, under a Lease. Both are named after the exporter: `stateful-loadbalancing` for `stateful_loadbalancing`, `stateful-loadbalancing-latency` for `stateful_loadbalancing/latency`. `namespace` is where they are; the sender's own by default. Outside a cluster, the sender reads the kubeconfig file `KUBECONFIG` names.

**`s3`**: any number of senders share the ring in one JSON file in a bucket of any service that speaks S3's API: AWS S3, MinIO, Cloudflare R2, OVHcloud and others. Each write is conditional: it goes through only if the file is still the copy the writer read (`If-Match` on its ETag, a tag the service gives each stored copy), so two proposers cannot both win. Before its first write, the store checks that the service refuses a write whose condition fails, and writes nothing to one that does not. The proposer role is a lease file next to it: `rings/team-a/latency.proposer.json` for the example, and a check file, `latency.check.json`, so `file_path` must not end in `.proposer.json` or `.check.json`. Senders read the ring every second, so a ring change may take a second longer to reach them. Calls are signed by the exporter itself, with no AWS SDK; tests check its signatures against AWS's own examples, and the escaping of each edge of the letters and digits a path may keep as they are.

Without `access_key_id` and `secret_access_key`, the store uses the pod's AWS role: its Kubernetes service account role (`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`) or EKS Pod Identity (`AWS_CONTAINER_CREDENTIALS_FULL_URI`), with keys that end by themselves and are renewed before they do. A secret read with `${file:...}` is read once, at start. The key needs `s3:GetObject` and `s3:PutObject` on the three files, or their folder.

The bucket must never lose a write it confirmed, or the ring could go back to an older version that senders already left. AWS S3 Standard keeps copies in several zones before it answers. Elsewhere, run the service so it does the same: not MinIO on one disk. Never restore an old copy of the file, never fail over to a bucket copied to another region, and keep lifecycle rules off the three files. `file_path` is required, so deployments that share a bucket each keep their own ring: give each its own.

Treat the right to write those files as the right to route data, as with the ConfigMap: give only the ring's own key that right. On AWS, a bucket policy can also refuse every write to them without a condition, so no other tool overwrites the ring by mistake. It is extra safety, and the store does not need it:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Deny",
    "Principal": "*",
    "Action": "s3:PutObject",
    "Resource": "arn:aws:s3:::ring-store/rings/team-a/latency*",
    "Condition": {"Null": {"s3:if-match": "true", "s3:if-none-match": "true"}}
  }]
}
```

Every write the store makes has a condition, its check file's too, so the policy covers all three files.

**`folder`**: senders on one machine, or on many machines sharing a folder over NFS 4.1 such as Amazon EFS, keep the ring as numbered files in a folder: `ring.1`, `ring.2`, and so on, one per change. A file is first written under a temporary name, flushed to disk, then linked to its number, which the file system refuses if the name is taken, so two proposers cannot both win. Old files are deleted by any sender after each write: an empty file such as `ring.boundary.6` says which numbers may go, and a sender that wrote or read a number at or under it starts again, so no paused sender brings an old ring back. The proposer role is a second chain in the same folder, `proposer.N`, with the same rules. No locks and no shared clock. Senders read the ring every second.

The folder must never lose a file it confirmed. Use a disk that keeps flushed writes (ext4, XFS, btrfs; not tmpfs). On NFS, use version 4.1 or newer, export with `sync`, and mount with `lookupcache=positive` or `lookupcache=none`, so a machine never remembers that a newer file is missing. Amazon EFS, in its regional kind, meets these rules and is the one shared folder this README names: it keeps each write in several zones before it answers, as S3 Standard does. A self-run NFS server, or a Kubernetes volume many pods can write at once, is only as safe as a server the store cannot see: prefer the `s3` store there. The store does not check these rules: they are yours to keep. Give each deployment its own folder.

### Routing key

`routing_key.default` is every signal's key; `traces`, `metrics`, `logs` or `profiles` gives that signal its own. Each name is looked up on the resource, then the scope, then the record; `trace_id`, `span.name`, `span.kind`, `log.severity`, `log.body` and `metric.name` are the record's own fields. `traces: [trace_id]` keeps each trace whole. Metrics are split per data point; a profile stays whole, and its key reads the profile's attributes. Profiles are still in development in the Collector: the pipeline needs its feature gate `service.profilesSupport`.

## On Kubernetes

Receivers: each pod a Collector (or your own service) with `ring_guard` in front of its OTLP receiver, as above. The sender that changes the ring opens each receiver once it has started, so a receiver refuses data for a second or two after it starts.

The senders' service account needs, in the store's namespace, ConfigMaps (get, list, watch, create, update) and Leases (get, create, update); in the receivers' namespace, Pods (get, list, watch) and Services (get). Limit the ConfigMap and Lease rights to the exporter's own name with `resourceNames` (all but `create`, which cannot be limited by name).

Treat the right to change or delete that ConfigMap as the right to route data: someone who can write it can stop delivery. What a name written there can reach depends on the service discovery: with `kubernetes` only a pod; with `dns` an IP address and a port, and with `dns_srv` a host name and a port, which are still any host; with `static` and `file`, an address used as written.

Never force-delete a receiver pod (`kubectl delete pod --force --grace-period=0`): its pod object goes while its process may still run, so the ring can change without fencing it and a key can have two owners for a while.

## The image

`ghcr.io/hotlinehq/otelcol-stateful-loadbalancer`, for amd64 and arm64: an OpenTelemetry Collector with this exporter, the `ring_guard` extension and the components a load-balancing tier uses (the list and why: [docs/decisions/scaffold.md](docs/decisions/scaffold.md), decision 5). Its default config only shows that it starts (`otlp` in, `debug` out); pass your own with `--config`. Each release has the tags `0.1.0`, `0.1` and `latest`; `edge` is the newest build of main. Every image is checked with govulncheck, signed with cosign, with an SBOM (the list of libraries inside) and build provenance. Each release on GitHub has the SBOM as a CycloneDX file per platform, and so does the `edge` pre-release, replaced on every change to main. The program reports our version (`--version`); the image's description names the Collector release inside. How to release: [docs/releasing.md](docs/releasing.md).

## Working on it

```
make test        # every module, with the race detector
make cover       # every function 100% covered
make lint        # golangci-lint and the repository's own checks
make ocb-check   # build an outside Collector with the builder
make collector   # build the image's Collector for this machine
make vulncheck   # Go's vulnerability scanner over every module
make tla-break   # the model checks that must find a broken rule
make tla-safety  # the model checks of the real algorithm (hours)
make tla-check CONFIG=break-blindWrite.cfg   # one model check
```

The Go version and the Collector release that every module builds with are pinned in one place, [.github/scripts/collector.env](.github/scripts/collector.env); change them only with `.github/scripts/update-collector.sh`, then update the numbers in [In your own Collector build](#in-your-own-collector-build). Dependabot sends one grouped pull request a week for the Go modules, the actions and the image's base; security updates still come on their own.

Rules for contributors, people and AI alike: [CLAUDE.md](CLAUDE.md).

## License

Apache 2.0.
