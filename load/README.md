# Load test

Measures what the stateful load balancer costs a record, how long records wait in its shard queues, and what happens when a receiver is down or the ring changes. Decisions: [docs/decisions/load-test.md](../docs/decisions/load-test.md).

## Run it

`make load` builds everything (`make load-build`) and runs every line; `make load LINES=steady-logs-200,outage-stop` runs some. `load/out/load -list` names the lines. A quick check that everything starts: `load/out/load -short 5s -lines steady-logs-200`.

Results go to `load/results/run-001`, `run-002` and so on, never over an earlier run. Each line has a folder per repeat (`checkout-1`, `checkout-2`, `checkout-3`) with k6's summary, the Collector's log and `result.json`, and one more, `checkout-profile`, with the Collector's profiles (see Profiles below). The run folder has `table.txt` (one row per repeat, nothing averaged), `overhead.txt` and `info.txt`. A run that lost a record, or let a key reach an older owner, ends with a list of them and exits with 1.

## What runs

- **The Collector under test**, built from `load/otelcol.yaml` by the Collector builder: the OTLP receiver, `file_storage` for the shard queues, `pprof` for the profile run, and this checkout's exporter. Its config, written per repeat: `static` receivers (or `file`, for the ring change), the `in_memory` store, 64 shards, routing by `load.key` (traces by `trace_id`).
- **Four fake receivers** (`load/fakes`), each the real `receiver.Guard` (the code that refuses calls from an old ring) in front of a handler that counts. They start closed, as a real receiver does, and the Collector's proposer opens them. They count every record, records that came twice, and records accepted by an older owner of their key after a newer one.
- **k6**, built with `load/k6otlp` by xk6 (`make load-k6`). The extension builds OTLP batches as protobuf in Go (`load/batch`); `load/k6/load.js` sends them at a fixed rate (calls keep coming on schedule even when replies slow down). Each call holds 100 records over 10 routing keys, out of 10,000 keys. Each record carries its number (`load.seq`), its key (`load.key`) and the time k6 made it.
- **The runner** (`load/run`, `load/cmd/load`): starts the rest, makes each line's fault happen on time, reads the Collector's own numbers over OTLP once a second, waits after k6 until every accepted record has arrived (at most 3 minutes), and writes the results.

## The numbers

- **p50, p95, p99 ms**: k6's `http_req_duration`, from sending a call until the answer is in. The load balancer answers once every part is on disk, so this is the time to queue, not to deliver.
- **refused**: calls answered 503, a full shard queue; the client sends again. **failed**: any other answer. **not sent**: calls k6 could not make on time, the limit of the test computer.
- **cpu us/record** and **KB/record**: the Collector's processor time (`otelcol_process_cpu_seconds`) and memory handed out (`otelcol_process_runtime_total_alloc_bytes`), from just before k6 to after the last record arrived, per record accepted.
- **peak MB**: the most memory the Collector held (`otelcol_process_memory_rss`).
- **oldest age s**: the highest oldest record age of any shard (`otelcol.statefulloadbalancer.oldest_record.age`: how old the oldest waiting record is). **age affected s** for the down receiver's shards, or in a ring change the shards that moved; **age others s** for the rest. **catch up s**: from the fault's end until every affected shard was under a second again; -1 if never.
- **queue MB**: the largest size of the queue's storage file. It does not shrink when the queue empties.
- **lost**: records the Collector accepted that had not arrived 3 minutes after the run; must be 0. **twice**: records that arrived again (delivery is at least once). **older owner**: records accepted by a receiver at an older ring version than another receiver already accepted their key at; must be 0.
- **overhead.txt**: each `steady-logs` repeat minus the `direct-logs` repeat of the same rate (k6 straight to one fake receiver): the extra answer time the load balancer adds.

The Collector, k6 and the fakes share one computer, so the numbers compare builds with each other, not with a real deployment.

## The lines

| Line | What it shows |
|---|---|
| `steady-<signal>-<rate>`, logs, traces and metrics | cost per record and answer time as the rate grows |
| `direct-logs-<rate>` | the baseline for the overhead |
| `spread-logs-50` | every call holds 100 keys, so it reaches every shard: each shard's worker sends about one record at a time, the worst case |
| `outage-refuse` | receiver 2 of 4 answers 503 from second 20 to 50: its shards' oldest record age grows, the others' does not, nothing is lost |
| `outage-stop` | the same with its process gone: connections refused; it comes back closed, with a new start token |
| `full-queue` | receiver 2 gone for 60 seconds with `queue.shard_size_mib: 1`: the client gets 503s, and every record that got a 200 still arrives |
| `ring-change` | a fifth receiver added at second 20: the moved shards wait for the fence, and no key reaches two owners |
| `long` | 5 minutes, one repeat: memory or disk that creeps up |

## Judging a change against another build

`make load-compare BASE_COLLECTOR=<the other build's load/out/otelcol/otelcol-load> BASE_COMMIT=<its commit>` measures the two in turn, a repeat of each, and writes `compare.txt`: per line, this checkout's range of change against the other build's middle repeat, from its best repeat to its worst. If even the worst is better, a fix is real, not noise.

In CI: Actions tab, "load test", Run workflow, with `compare_with` a full commit id (`git rev-parse origin/main`).

## Profiles

After a line's measured repeats, each build runs it once more, faults included, with Go's profile pages switched on in the Collector (contrib's `pprof` extension, on `127.0.0.1`). That run saves `cpu.pprof` (where processor time goes, over the run minus 2 seconds at each end) and `allocs.pprof` (where memory is handed out) in `<line>/<build>-profile`. Taking a profile slows the Collector, so that run is left out of every table; a record it loses still counts as a broken promise. A profile run that fails, such as with an older build that has no profile pages, is only a warning. The `direct` lines have no Collector and get none. Open one with `go tool pprof -http=: load/results/run-001/steady-logs-400/checkout-profile/cpu.pprof`.

With `GRAFANA_PYROSCOPE_URL` (Grafana Cloud's store for profiles), `GRAFANA_PYROSCOPE_USERNAME` (its user id) and `GRAFANA_PYROSCOPE_PASSWORD` (a token that may write profiles) set, both files also go to Pyroscope as `stateful-loadbalancer-load{load_line, load_signal, load_rate, service_version}`, the labels the Collector's own numbers carry. Without the address nothing is sent, and a failed upload is only a warning.

## Grafana Cloud

Only when set, so a run without them is unchanged. k6's numbers by Prometheus remote write: `K6_PROMETHEUS_RW_SERVER_URL` (ending in `/api/prom/push`), `K6_PROMETHEUS_RW_USERNAME` (the Prometheus instance id), `K6_PROMETHEUS_RW_PASSWORD`. The Collector's own numbers by OTLP every 10 seconds: `GRAFANA_OTLP_ENDPOINT` (ending in `/otlp`), `GRAFANA_OTLP_USERNAME` (the stack's instance id), `GRAFANA_OTLP_PASSWORD`. Every series carries `service.name: stateful-loadbalancer-load` (k6: the tag `service`), the commit and the line.

In CI every password is the one secret `GRAFANA_CLOUD_TOKEN`, a Grafana Cloud access policy token that may write metrics, logs, traces and profiles. The addresses and ids, Pyroscope's too, are repository variables of the same names.

## CI

`.github/workflows/load-test.yml`. A pull request builds the load test and runs `make load-test`, which includes one tiny line through the real Collector and k6. A push to main runs every line on the new main. The measuring job runs on our own machine, the Oracle ARM runner labelled `hotline-load` that Hotline shares (load test decision 2).
