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
- **Ring store**: the one shared record of the ring in use (Kubernetes, S3). Every load balancer pod reads it.
- **Service discovery**: tells the load balancer which receivers exist and which are gone (Kubernetes, DNS, a file).
- **Proposer**: the one load balancer pod that writes ring changes to the ring store.
- **Floor**: the lowest version a receiver still accepts. A call with an older version gets a 503, and the pod tries again later.
- **Fence call**: an empty call from the proposer that raises a receiver's floor. The receiver answers 200 once its floor is raised.
- **Closed**: a receiver that just started refuses every call until the proposer opens it, with a fence call that carries its new **start token**.

## The problem: two owners for one key

Load balancer pods don't switch rings at the same moment. A slow or frozen pod can keep using the old ring for seconds or minutes. Without fencing, it keeps sending a key to the key's old owner while the other pods send it to the new owner. Both receivers save it, so the key's data is split between two receivers.

![One key, two load balancer pods, one fence: the old owner refuses the slow pod's call, which goes to the new owner once the pod reads ring 2](fencing/fence-two-owners.svg)

The fence makes the old owner refuse old versions before any pod uses the new ring. The slow pod loses nothing: its call stays on its disk, and it sends the call again once it reads the new ring.

## How a closed receiver is opened

The receiver makes its own start token: a fresh random value each time it starts, kept only in memory. The proposer never makes one. The token is not a secret: a closed receiver names it in every answer. The proposer sends every receiver a probe call every 2 seconds, an empty call without the version, which the receiver answers naming its token while closed, so it hears the token within one round. It then reads the ring store fresh and sends the token back with the version it just read (`next` if a change is pending, otherwise `current`).

![A restarted receiver makes its own token and names it in its answers. A data call gets a 503; a fence call without the token raises the floor and gets a 200, but leaves the receiver closed. The proposer reads the store, then opens the receiver with the version and the token](fencing/opening.svg)

The token keeps no one out. It ties the opening call to a store reading made after this start, so an opening call from before a restart, built from an older reading, can never open the receiver (case 4 below).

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
| The ring store loses a write it confirmed | The proposer reuses a version with other receivers | Only a ring store that never loses a confirmed write is allowed (below) | [`repair/break-noRepair.cfg`](repair/break-noRepair.cfg) |

## Each case in pictures

Each column is one process, and time runs downward. A slanted arrow is a call on the network: it leaves at the top end and arrives at the arrow head. Blue marks fence calls and floors, red the step that breaks the rule, and the red band the stretch where key K has two owners. The first picture of each case breaks the rule; the second keeps it, and the old call is refused.

### 1. A slow pod still uses the old ring

**Rule broken:**

![Without a fence, nothing tells A that it no longer owns K, so it saves the slow pod's call while B saves pod 2's](fencing/case1-broken.svg)

**Rule kept, the call is refused:**

![With the fence, A's floor is already 2 when the slow pod arrives: A refuses it, and the retry lands on B](fencing/fence-two-owners.svg)

Before the commit, every receiver of the old ring raises its floor to the new version and only then answers 200.

### 2. A receiver answers the fence before raising its floor

**Rule broken:**

![A answers 200 while its floor is still 1, the proposer commits, and the slow pod's version 1 call gets in](fencing/case2-broken.svg)

**Rule kept, the call is refused:**

![A saves what it already let in, raises its floor, then answers 200; the slow pod's version 1 call is refused](fencing/case2-kept.svg)

Raise the floor first, then answer. Before raising it, wait until every data call already let through is saved, so the old owner's last save always comes before the new owner's first.

### 3. A receiver restarts and forgets its floor

**Rule broken:**

![A restarts open with floor 0 and saves the slow pod's version 1 call while B owns K](fencing/case3-broken.svg)

**Rule kept, the call is refused:**

![A restarts closed and refuses the slow pod; the proposer opens it at version 2, and the slow pod's retry at version 1 is still refused](fencing/case3-kept.svg)

Start closed after every start. Keeping the old floor on disk instead is not enough either.

### 4. An old opening call arrives after a second restart

**Rule broken:**

![An opening call held up on the network arrives after A restarted a second time; if A opened on any token, its floor would be 1 and the slow pod would get in](fencing/case4-broken.svg)

**Rule kept, the call is refused:**

![The held-up call carries T1, made before the second restart, so A refuses it and stays closed, and the slow pod is refused too](fencing/case4-kept.svg)

Only the current start token opens a receiver.

### 5. Service discovery reports a running receiver as gone

**Rule broken:**

![Discovery says A is gone while it runs, so the commit skips its fence and the slow pod's version 1 call gets in](fencing/case5-broken.svg)

**Rule kept, the call is refused:**

![With Kubernetes, the proposer asks whether A's pod still exists; it does, so the commit waits until A answers the fence, then the slow pod is refused](fencing/case5-kept.svg)

The commit waits for every receiver of the old ring until it answers the fence or is really gone (next section).

### 6. A pod puts the newest version on a call routed with an older ring

**Rule broken:**

![Pod 1 picks A with ring 1 but writes version 2 on the call, so A, fenced at 2, saves it while B owns K](fencing/case6-broken.svg)

**Rule kept, the call is refused:**

![The call carries version 1, the ring that picked A, so A refuses it and the pod picks the owner again with ring 2](fencing/case6-kept.svg)

A call carries the version of the ring that picked its owner. If it is refused, the pod picks the owner again from the ring it holds then and writes that ring's version.

### 7. Two proposers write at once

**Rule broken:**

![Both proposers read ring 1 and write ring 2 blindly, so ring 2 means A, B to one pod and A, C to another](fencing/case7-broken.svg)

**Rule kept, the call is refused:**

![Each write says the version it expects to find; the second write finds 2, not 1, and is refused](fencing/case7-kept.svg)

Every write to the ring store is a compare-and-swap.

### 8. The ring store loses a write it confirmed

**Rule broken:**

![The store confirms ring 2 and then goes back to 1; the next change reuses version 2 for other receivers, and B and C both accept version 2](fencing/case8-broken.svg)

**Rule kept, the call is refused:**

![A store that keeps its writes makes the next change version 3, so B fences at 3 and refuses pod 1's version 2 call](fencing/case8-kept.svg)

Only a ring store that never loses a confirmed write is allowed (below). Receivers name their floor in every answer, but no part of the load balancer reads it yet, so nothing notices a store that went back.

## How the proposer decides a receiver is really gone

At commit time the proposer takes every receiver of the old ring that has not answered the fence at the new version, and asks service discovery which of them are gone. Only those are skipped; the others are waited for, and the fence call is retried. A receiver that is down, frozen, cut off, not ready or shutting down is not gone. What "gone" means depends on the discovery:

| Discovery | Gone means | How it is checked | How safe |
|---|---|---|---|
| Kubernetes pods | The pod object is deleted, or its phase is Failed or Succeeded (every container stopped for good, as for an evicted pod) | A fresh read of each pod from the Kubernetes API server, not the local copy, which can lag (`store/kube/pods.go`) | Strong: such a pod can never accept a call |
| DNS addresses | The last good lookup no longer lists its address | A failed or empty lookup keeps the last good list. IPv4 and IPv6 are looked up apart, so one failing half can't make the other look gone | Weaker: it trusts DNS to drop only receivers that stopped. A pod shutting down or not ready can leave DNS while it still runs (spec, exporter decisions 30 and 31) |
| DNS SRV records | The last good lookup no longer lists its target | As for DNS | As for DNS |
| File | The last good read no longer lists it | The file must end with YAML's end marker, so a half-written file is not taken; a missing file keeps the last list | As safe as whoever edits the file |
| Fixed list in the config | Never | Nothing to check | Every change waits until each old receiver answers |

Before the first good lookup nothing is gone, so a proposer that just restarted waits rather than guesses.

## Why the ring store must never lose a confirmed write

Some stores can confirm a write and then lose it: Redis when a copy takes over from a server that died, or a database restored from an old backup. The ring store would then hold an older ring than some load balancer pods and receivers have seen, and the next change would reuse a version number with other receivers. Two load balancer pods would send the same key, at the same version, to two owners.

We studied repairing this on its own: the proposer notices a receiver's floor above the store and writes a fresh ring above it ([repair/README.md](repair/README.md)). It needs five extra rules, a floor file on every receiver, and every removed receiver stopped at once, and it still fails if the proposer restarts during a repair. So the ring store must never lose a confirmed write instead (store decision 27):

- **Allowed:** Kubernetes (etcd); an S3 bucket that keeps copies in several zones before it answers (store decision 29); later a database that confirms only once its standby has the write, such as Postgres with a synchronous standby.
- **Refused:** Redis Cluster, Sentinel and hosted Redis with failover; a bucket that fails over to a copy in another region, or is restored from an old copy.

## When each part crashes

A crash only ever costs time. Calls wait in the app or on a load balancer pod's disk until a receiver saves them, and no key gets a second owner.

![Where state lives and what survives a crash: senders, the load balancer with its pods and proposer, receivers, the ring store and service discovery](fencing/crash-recovery.svg)

| What crashes | What it loses | Recovery path | What waits meanwhile |
|---|---|---|---|
| A sender (an app) | Calls it had not handed over | Its own retry. The load balancer answers 503 while it can't save a call, so the sender keeps the data | That sender's calls |
| A load balancer pod | Its memory, not its disk | It restarts with its disk queue, reads the ring store, and sends the queue again. A receiver may get a call twice, always from the same owner's ring | Only that pod's calls |
| The proposer (a load balancer pod) | Its role | The role runs out after 15 seconds and another pod takes it. It reads the pending change from the ring store, fences again and finishes. If the old one wakes up, its writes fail the compare-and-swap | Ring changes only |
| A receiver | Its memory and its floor | It starts closed and names its new start token in every answer. The proposer reads the ring store and opens it with the version and that token | Its keys, in the pods' queues; ring changes wait for it unless service discovery says it is gone |
| The ring store, no data lost | Nothing | Pods keep the ring they have and keep sending. The proposer retries its writes | Ring changes only |
| Service discovery | Its answers, for a while | The proposer keeps the receivers it knows and changes nothing until discovery answers again | Ring changes only |
| A reply on the network | One answer | The pod sends the call again. The proposer sends a fence call again | That call |
| Everything at once | All memory | Pods come back with their disks, the proposer opens the receivers, the queues drain | Everything, until the receivers are open |

## Not covered yet

- The design trusts the ring store to keep every confirmed write. A store restored from an old backup breaks that, so restoring one needs a person: stop the load balancer pods, and give the restored ring a version above every receiver's floor.
- Whether a usual change must also fence the receivers of the new ring is still open.
- A receiver frozen or cut off from the proposer stops ring changes until someone deletes its pod. That is safe but stuck, so it needs an alert.

Sources: [../spec.md](../spec.md), [../receiver-contract.md](../receiver-contract.md), [README.md](README.md), [repair/README.md](repair/README.md), [../decisions/store.md](../decisions/store.md).
