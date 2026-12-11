# What fencing protects, and how the ring recovers

Fencing exists for one reason: so that a key never has two owners, even while the ring changes, pods freeze or crash, or the ring store loses a write. The floor file is the one new piece needed for the last case.

The rules here are checked by the model in this folder ([README.md](README.md)) and by the repair model ([repair/README.md](repair/README.md)).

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
- **Floor file** (proposed): a small file where a receiver keeps its floor, so a restart does not forget it.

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
| The ring store loses a write it confirmed | The proposer reuses a version with other receivers | The proposer sees a floor above the ring store and repairs the ring (next section) | [`repair/break-*.cfg`](repair/) |

## When the store loses a write: how the floor file helps

A ring store such as Redis can lose a write it already confirmed, when a copy takes over from a server that died. The ring store then holds an older ring than some load balancer pods and receivers have seen. The only place that still remembers the newer version is the receivers' floors. A floor kept in memory dies with a restart. A floor kept in a file survives it.

![After a lost write: Receiver 1 restarts with floor 2 from its file, the proposer sees the store went back, and repairs the ring at version 3](fencing/lost-write-repair.svg)

Without the file, the restart erases the last trace of ring 2, so the proposer can't know anything is wrong. With the file, the receiver's own answer shows a floor above the store. The proposer then repairs the ring on its own, and nobody has to step in.

The repair is safe only with five rules. The model check found two owners whenever one of them was left out:

1. The repair fences every receiver that service discovery does not report gone, not only the ones it wants. This includes a receiver that the lost ring added and that was scaled down later.
2. A fence answer says the receiver's floor. If any floor is at or above the new ring's version, the proposer picks a higher version.
3. A fence answer counts only for the ring it was sent for, because a lost write can bring a version number back with other receivers.
4. Each receiver keeps its floor in a file. It still starts closed, and only its new start token opens it.
5. A commit waits for a receiver that is down until it is back. It moves on without it only when the receiver is really gone.

## When each part crashes

A crash only ever costs time. Calls wait in the app or on a load balancer pod's disk until a receiver saves them, and no key gets a second owner.

![Where state lives and what survives a crash: senders, the load balancer with its pods and proposer, receivers with the floor file, the ring store and service discovery](fencing/crash-recovery.svg)

| What crashes | What it loses | Recovery path | What waits meanwhile |
|---|---|---|---|
| A sender (an app) | Calls it had not handed over | Its own retry. The load balancer answers 503 while it can't save a call, so the sender keeps the data | That sender's calls |
| A load balancer pod | Its memory, not its disk | It restarts with its disk queue, reads the ring store, and sends the queue again. A receiver may get a call twice, always from the same owner's ring | Only that pod's calls |
| The proposer (a load balancer pod) | Its role | The role runs out after 15 seconds and another pod takes it. It reads the pending change from the ring store, fences again and finishes. If the old one wakes up, its writes fail the compare-and-swap | Ring changes only |
| A receiver | Its memory; its floor too, unless it has a floor file | It starts closed and answers 503 with its new start token. The proposer reads the ring store and opens it with the version and that token | Its keys, in the pods' queues; ring changes wait for it unless service discovery says it is gone |
| The ring store, no data lost | Nothing | Pods keep the ring they have and keep sending. The proposer retries its writes | Ring changes only |
| The ring store loses a write (failover, old backup) | The newest ring | The proposer hears a floor above the ring store, writes a new ring above every floor, fences every receiver that service discovery does not report gone, then commits. Needs the floor file | Ring changes, and calls refused during the repair |
| Service discovery | Its answers, for a while | The proposer keeps the receivers it knows and changes nothing until discovery answers again | Ring changes only |
| A reply on the network | One answer | The pod sends the call again. The proposer sends a fence call again | That call |
| Everything at once | All memory | Pods come back with their disks, the proposer opens the receivers, the queues drain | Everything, until the receivers are open |

## Not covered yet

- The repair model checks one proposer and one lost write. Two proposers during a repair, and a second loss during the repair, are not checked.
- If every receiver that remembers the lost version is gone for good, nothing remembers it. The model never reports a receiver gone, so it does not test this case.
- Whether a usual change must also fence the receivers of the new ring is still open.
- A receiver frozen or cut off from the proposer stops ring changes until someone deletes its pod. That is safe but stuck, so it needs an alert.

Sources: [../spec.md](../spec.md), [README.md](README.md), [repair/README.md](repair/README.md).
