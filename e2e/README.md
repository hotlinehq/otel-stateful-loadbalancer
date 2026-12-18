# Fault tests

Step 6 of [the work plan](../docs/work-plan.md): real sender processes are frozen, killed and restarted, and every scenario checks the spec's two promises ([docs/spec.md](../docs/spec.md)): every record a sender answered with success arrives at a receiver, and no key is accepted by an older owner after a newer owner accepted it.

The scenarios are in [features/faults.feature](features/faults.feature) and [features/replay.feature](features/replay.feature), as plain Given, When, Then lines, run by godog (scaffold decision 10). Each step sits behind one SUT struct per area: the receivers, the senders, the ring in its store, and the records.

## What runs

- **Two senders**: the Collector `make load-collector` builds (the OTLP receiver, a disk queue, this checkout's exporter), each a real process with its own port and folder, so a killed sender finds its queue again.
- **Fake receivers** (`load/fakes`): the real receiver guard in front of a counter that knows which records arrived and whether a key reached an older owner. Each also keeps what it got since it last started, as a stateful service keeps its state in memory, so the replay scenarios check that each key's owner holds every record of its keys after a restart, a moved shard, or a restart while no new records come (exporter decisions 36 to 41).
- **The store** the senders share, named by `E2E_STORE`: `folder` (a folder on this machine), `s3` (the fake S3 service `store/s3/s3test`, which serves a bucket kept in memory over HTTP) or `kubernetes` (the fake API server `store/kube/kubetest`, reached through a kubeconfig file).
- **Records**: numbered log records sent through every sender, 200 a call over 4 of 16 keys, every 10 milliseconds.

## Run it

`make e2e` runs every scenario on the folder store; `make e2e E2E_STORE=s3` or `E2E_STORE=kubernetes` on another. One scenario: `cd e2e && GOWORK=off E2E_FEATURES=features/faults.feature:17 go test ./...`. A failed scenario prints each sender's Collector log.

In CI the `e2e` workflow runs the three stores side by side, on every pull request and push to main.
