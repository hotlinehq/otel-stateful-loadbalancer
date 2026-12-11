# What fencing protects, and how the ring recovers

Fencing exists for one reason: so that a key never has two owners, even while the ring changes or pods freeze or crash. It relies on one thing from the ring store: it never loses a write it confirmed.

The rules here are checked by the model in this folder ([README.md](README.md)).

## Words

The system has three main parts: senders, the load balancer and receivers. The load balancer uses two more parts of its own: the ring store and service discovery.

- **Sender**: an app that sends telemetry calls to the load balancer.
- **Load balancer**: the Collector pods that route each call to the receiver that owns its key. Each pod keeps calls in a queue on its disk until a receiver says it saved them. (The model calls these pods "senders", because they send to receivers.)
- **Receiver**: a pod of the stateful service. It owns some keys.
- **Key**: the routing key of a call, such as a trace ID. All calls with the same key must reach the same receiver.
- **Ring**: the list of receivers that decides which receiver owns each key. Every ring has a **version** number that only goes up.
- **Ring store**: the one shared record of the ring in use (Kubernetes, Redis). Every load balancer pod reads it.
- **Service discovery**: tells the load balancer which receivers exist and which are gone (Kubernetes, DNS, a file).
- **Proposer**: the one load balancer pod that writes ring changes to the ring store.
- **Floor**: the lowest version a receiver still accepts. A call with an older version gets a 503, and the pod tries again later.
- **Fence call**: an empty call from the proposer that raises a receiver's floor. The receiver answers 200 once its floor is raised.
- **Closed**: a receiver that just started refuses every call until the proposer opens it, with a fence call that carries its new **start token**.

## The problem: two owners for one key

Load balancer pods don't switch rings at the same moment. A slow or frozen pod can keep using the old ring for seconds or minutes. Without fencing, it keeps sending a key to the key's old owner while the other pods send it to the new owner. Both receivers save it, so the key's data is split between two receivers.

![One key, two load balancer pods, one fence: the old owner refuses the slow pod's call, which goes to the new owner once the pod reads ring 2](fencing/fence-two-owners.svg)

The fence makes the old owner refuse old versions before any pod uses the new ring. The slow pod loses nothing: its call stays on its disk, and it sends the call again once it reads the new ring.

## Every problem fencing protects against

Each row is a way to get two owners for one key. For each one, the model check breaks the rule on purpose and finds two owners, which shows the rule is needed.

| Problem | Without the rule | The rule that prevents it | Model check |
|---|---|---|---|
| A slow or frozen load balancer pod still uses the old ring | It sends the key to the old owner while other pods send it to the new one | Before a commit, the proposer fences every receiver of the old ring, so the old owner refuses old versions | [`vote.cfg`](vote.cfg) (the version in call headers alone is not enough) |
| A receiver says 200 before it raises its floor | The proposer commits while the old owner still accepts old calls | Raise the floor first, then answer | [`break-ackFirst.cfg`](break-ackFirst.cfg) |
| A receiver restarts and forgets its floor | It accepts old calls again | It starts closed and accepts nothing until the proposer opens it | [`break-blindRestart.cfg`](break-blindRestart.cfg), [`break-diskFloor.cfg`](break-diskFloor.cfg) |
| An old opening call arrives after a second restart | It opens the receiver at an old version | Only the current start token opens a receiver | [`break-closedStart.cfg`](break-closedStart.cfg) |
| Service discovery reports a running receiver as gone | The commit skips it, so it is never fenced | The commit waits for every receiver that is not really gone | [`break-falseGone.cfg`](break-falseGone.cfg) |
| A pod puts the newest version on a call it routed with an older ring | The old owner accepts it | A call carries the version of the ring that picked its owner | [`break-mixedHeader.cfg`](break-mixedHeader.cfg) |
| Two proposers write at once | Two different rings get the same version | Compare-and-swap: a write goes through only if the ring store still holds what the proposer read | [`break-blindWrite.cfg`](break-blindWrite.cfg) |
| The ring store loses a write it confirmed | The proposer reuses a version with other receivers | Only a ring store that never loses a confirmed write is allowed (next section) | [`repair/break-noRepair.cfg`](repair/break-noRepair.cfg) |

## Why the ring store must never lose a confirmed write

Some stores can confirm a write and then lose it: Redis when a copy takes over from a server that died, or a database restored from an old backup. The ring store would then hold an older ring than some load balancer pods and receivers have seen, and the next change would reuse a version number with other receivers. Two load balancer pods would send the same key, at the same version, to two owners.

We studied repairing this on its own: the proposer notices a receiver's floor above the store and writes a fresh ring above it ([repair/README.md](repair/README.md)). It needs five extra rules, a floor file on every receiver, and every removed receiver stopped at once, and it still fails if the proposer restarts during a repair. So the ring store must never lose a confirmed write instead (store decision 27):

- **Allowed:** Kubernetes (etcd); one Redis server that writes to disk before it answers; later a database that confirms only once its standby has the write, such as Postgres with a synchronous standby.
- **Refused:** Redis Cluster, Sentinel and hosted Redis with failover.

## When each part crashes

A crash only ever costs time. Calls wait in the app or on a load balancer pod's disk until a receiver saves them, and no key gets a second owner.

![Where state lives and what survives a crash: senders, the load balancer with its pods and proposer, receivers, the ring store and service discovery](fencing/crash-recovery.svg)

| What crashes | What it loses | Recovery path | What waits meanwhile |
|---|---|---|---|
| A sender (an app) | Calls it had not handed over | Its own retry. The load balancer answers 503 while it can't save a call, so the sender keeps the data | That sender's calls |
| A load balancer pod | Its memory, not its disk | It restarts with its disk queue, reads the ring store, and sends the queue again. A receiver may get a call twice, always from the same owner's ring | Only that pod's calls |
| The proposer (a load balancer pod) | Its role | The role runs out after 15 seconds and another pod takes it. It reads the pending change from the ring store, fences again and finishes. If the old one wakes up, its writes fail the compare-and-swap | Ring changes only |
| A receiver | Its memory and its floor | It starts closed and answers 503 with its new start token. The proposer reads the ring store and opens it with the version and that token | Its keys, in the pods' queues; ring changes wait for it unless service discovery says it is gone |
| The ring store, no data lost | Nothing | Pods keep the ring they have and keep sending. The proposer retries its writes | Ring changes only |
| Service discovery | Its answers, for a while | The proposer keeps the receivers it knows and changes nothing until discovery answers again | Ring changes only |
| A reply on the network | One answer | The pod sends the call again. The proposer sends a fence call again | That call |
| Everything at once | All memory | Pods come back with their disks, the proposer opens the receivers, the queues drain | Everything, until the receivers are open |

## Not covered yet

- The design trusts the ring store to keep every confirmed write. A store restored from an old backup breaks that, so restoring one needs a person: stop the load balancer pods, and give the restored ring a version above every receiver's floor.
- Whether a usual change must also fence the receivers of the new ring is still open.
- A receiver frozen or cut off from the proposer stops ring changes until someone deletes its pod. That is safe but stuck, so it needs an alert.

Sources: [../spec.md](../spec.md), [README.md](README.md), [repair/README.md](repair/README.md), [../decisions/store.md](../decisions/store.md).
