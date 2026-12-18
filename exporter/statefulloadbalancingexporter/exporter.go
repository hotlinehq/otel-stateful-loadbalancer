package statefulloadbalancingexporter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/metadata"
	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/shardqueue"
	"github.com/hotlinehq/otel-stateful-loadbalancer/proposer"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
	"k8s.io/client-go/kubernetes"
)

var (
	// ErrReceiverAddress refuses to start with a receiver address that is
	// not an http or https URL with a host.
	ErrReceiverAddress = errors.New("receivers: an address the protocol cannot use: http needs an http or https URL with a host and no user name, grpc needs host:port")
	// ErrStorageNotFound refuses to start when no extension has the name in
	// queue.storage.
	ErrStorageNotFound = errors.New("queue.storage: the storage extension is not in the Collector's extensions")
	// ErrNotAStorage refuses to start when the extension named in
	// queue.storage cannot store anything.
	ErrNotAStorage = errors.New("queue.storage: the extension is not a storage extension")
	// ErrStoredVersion refuses to start when the ring kept on disk cannot
	// be read: guessing could go below what the receivers hold.
	ErrStoredVersion = errors.New("the ring kept on disk cannot be read")
)

// ringExporter sends each part of a batch to its owner in the ring. One
// serves every pipeline that names it (decision 6): each pipeline starts
// and shuts it down, and only the first start and the last shutdown do
// the work. The Collector's queue and retry wrap it: a part not answered
// 200 comes back and is routed again. It follows the store's ring, and
// runs the proposer while it holds the role (decision 18).
type ringExporter struct {
	config   *Config
	settings exporter.Settings
	// Each signal's routing key: its own list, or the default.
	traceKeys, metricKeys, logKeys, profileKeys keys
	// forget takes this exporter out of its factory's list after the last
	// shutdown, so a Collector that reloads its config starts a new one.
	forget func()

	lock      sync.Mutex
	users     int
	transport transport
	// disk is the in_memory store's storage, closed at shutdown.
	disk storage.Client
	// stop ends the ring watch and the proposer; running waits for them.
	stop    context.CancelFunc
	running sync.WaitGroup

	// Each signal's lane, and all of them for the senders, the refile and
	// the gauge (decision 32).
	traces   *signalLane[ptrace.Traces]
	metrics  *signalLane[pmetric.Metrics]
	logs     *signalLane[plog.Logs]
	profiles *signalLane[pprofile.Profiles]
	lanes    []lane
	// queueDisk is the storage client the shard queues live in, closed at
	// shutdown.
	queueDisk storage.Client
	// filing is held to read while a batch is queued or a part is sent,
	// and to write while the queues are refiled and the ring is swapped,
	// so no part is sent by a ring whose shard count it was not filed by.
	filing sync.RWMutex

	ringLock sync.RWMutex
	owners   ring.Ring
	version  ring.Version
	// shards is the shard count of the ring in use; 0 before the first.
	shards int
	// refiling says a refile started and has not finished: the queues hold
	// parts filed by two counts, and nothing is sent.
	refiling bool
	// changed is closed when the ring in use changes, or a start token in
	// tokens, then replaced: it wakes the senders. ringChanged is closed
	// only when the ring in use changes: it wakes the token probes, which
	// change tokens themselves.
	changed, ringChanged chan struct{}
	// tokens holds, with a retention, the start token each owner of a
	// shard named in its answer to this sender's last probe call: "" for
	// a guard too old to name it. An owner not in it has not answered yet.
	// The map is replaced, never changed.
	tokens map[string]string
	// senders is how many shards of each lane have a sender running.
	senders int

	// telemetry reports the age of the oldest queued records (decision 33).
	telemetry *metadata.TelemetryBuilder
}

func newRingExporter(config *Config, settings exporter.Settings, forget func()) *ringExporter {
	routing := config.RoutingKey
	return &ringExporter{
		config: config, settings: settings, forget: forget,
		traceKeys:   ownOrDefault(routing.Traces, routing.Default),
		metricKeys:  ownOrDefault(routing.Metrics, routing.Default),
		logKeys:     ownOrDefault(routing.Logs, routing.Default),
		profileKeys: ownOrDefault(routing.Profiles, routing.Default),
		changed:     make(chan struct{}),
		ringChanged: make(chan struct{}),
	}
}

// start, the first time, opens the store and the receivers, makes the
// client of the protocol, then follows the store's ring and bids for the
// proposer role.
func (e *ringExporter) start(ctx context.Context, host component.Host) error {
	e.lock.Lock()
	defer e.lock.Unlock()
	e.users++
	if e.users > 1 {
		return nil
	}
	if err := e.begin(ctx, host); err != nil {
		// Forgotten, so a Collector that retries with a new config gets
		// a new exporter rather than this one with the old config.
		e.users--
		e.forget()
		return err
	}
	return nil
}

func (e *ringExporter) begin(ctx context.Context, host component.Host) error {
	if static := e.config.Receivers.Static; len(static) > 0 {
		if _, err := ring.New(static); err != nil {
			return fmt.Errorf("receivers: %w", err)
		}
	}
	if err := e.openQueues(ctx, host); err != nil {
		return err
	}
	run, stop := context.WithCancel(context.Background())
	ringStore, where, err := e.open(ctx, run, host)
	if err != nil {
		stop()
		return errors.Join(err, e.closeQueues(ctx))
	}
	var sender transport
	if e.config.GRPC.HasValue() {
		sender, err = newGRPCTransport(ctx, host, e.settings.TelemetrySettings, e.config, where.address)
	} else {
		sender, err = newHTTPTransport(ctx, host, e.settings.TelemetrySettings, e.config, where.address)
	}
	if err == nil {
		var watch <-chan store.State
		if watch, err = ringStore.Watch(run); err == nil {
			err = e.startGauge()
		}
		if err == nil {
			e.transport, e.stop = sender, stop
			e.running.Add(2)
			// uncaught: it only reads the store's states, refiles the queues
			// and swaps the ring.
			go e.follow(run, watch, sender, where)
			// uncaught: Round only reads and writes the store and sends fence
			// calls, as the send path does with no catcher.
			go e.propose(run, ringStore, fencing{receivers: where, transport: sender})
			if e.keepsParts() {
				e.running.Add(2)
				// uncaught: it only sends probe calls, as the proposer does
				// with no catcher.
				go e.learnTokens(run, sender)
				// uncaught: it only deletes kept parts from the queues.
				go e.expire(run)
			}
			return nil
		}
		err = errors.Join(err, sender.close())
	}
	stop()
	return errors.Join(err, e.closeStore(ctx), e.closeQueues(ctx))
}

// openQueues opens each signal's shard queues in the storage extension
// queue.storage names (decision 32).
func (e *ringExporter) openQueues(ctx context.Context, host component.Host) error {
	disk, err := e.openDisk(ctx, host, "queue")
	if err != nil {
		return err
	}
	e.queueDisk = disk
	limit := int64(e.config.Queue.ShardSizeMiB) << 20
	e.traces = &signalLane[ptrace.Traces]{
		signal: "traces",
		byShard: func(batch ptrace.Traces, shardOf func([]byte) int) (map[int]ptrace.Traces, error) {
			return splitTraces(batch, e.traceKeys, shardOf), nil
		},
		oldest:    oldestSpan,
		marshal:   (&ptrace.ProtoMarshaler{}).MarshalTraces,
		unmarshal: (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces,
		send: func(ctx context.Context, owner string, v ring.Version, token, callKind string, part ptrace.Traces) error {
			return e.transport.sendTraces(ctx, owner, v, token, callKind, part)
		},
	}
	e.metrics = &signalLane[pmetric.Metrics]{
		signal: "metrics",
		byShard: func(batch pmetric.Metrics, shardOf func([]byte) int) (map[int]pmetric.Metrics, error) {
			return splitMetrics(batch, e.metricKeys, shardOf), nil
		},
		oldest:    oldestPoint,
		marshal:   (&pmetric.ProtoMarshaler{}).MarshalMetrics,
		unmarshal: (&pmetric.ProtoUnmarshaler{}).UnmarshalMetrics,
		send: func(ctx context.Context, owner string, v ring.Version, token, callKind string, part pmetric.Metrics) error {
			return e.transport.sendMetrics(ctx, owner, v, token, callKind, part)
		},
	}
	e.logs = &signalLane[plog.Logs]{
		signal: "logs",
		byShard: func(batch plog.Logs, shardOf func([]byte) int) (map[int]plog.Logs, error) {
			return splitLogs(batch, e.logKeys, shardOf), nil
		},
		oldest:    oldestLog,
		marshal:   (&plog.ProtoMarshaler{}).MarshalLogs,
		unmarshal: (&plog.ProtoUnmarshaler{}).UnmarshalLogs,
		send: func(ctx context.Context, owner string, v ring.Version, token, callKind string, part plog.Logs) error {
			return e.transport.sendLogs(ctx, owner, v, token, callKind, part)
		},
	}
	e.profiles = &signalLane[pprofile.Profiles]{
		signal: "profiles",
		// A batch that points outside its table is dropped: queueing or
		// sending it again would fail again, for ever.
		byShard: func(batch pprofile.Profiles, shardOf func([]byte) int) (map[int]pprofile.Profiles, error) {
			parts, err := splitProfiles(batch, e.profileKeys, shardOf)
			if err != nil {
				return nil, consumererror.NewPermanent(err)
			}
			return parts, nil
		},
		oldest:    oldestProfile,
		marshal:   (&pprofile.ProtoMarshaler{}).MarshalProfiles,
		unmarshal: (&pprofile.ProtoUnmarshaler{}).UnmarshalProfiles,
		send: func(ctx context.Context, owner string, v ring.Version, token, callKind string, part pprofile.Profiles) error {
			return e.transport.sendProfiles(ctx, owner, v, token, callKind, part)
		},
	}
	e.lanes = []lane{e.traces, e.metrics, e.logs, e.profiles}
	for _, l := range e.lanes {
		if err := l.open(ctx, disk, limit); err != nil {
			return errors.Join(err, e.closeQueues(ctx))
		}
	}
	return nil
}

// closeQueues closes the shard queues' storage client.
func (e *ringExporter) closeQueues(ctx context.Context) error {
	disk := e.queueDisk
	e.queueDisk = nil
	return disk.Close(ctx)
}

// open gives the store and the receivers the config names. Kubernetes,
// DNS and file receivers are followed until run ends.
func (e *ringExporter) open(ctx, run context.Context, host component.Host) (ringStore, receivers, error) {
	var client kubernetes.Interface
	var namespace string
	if e.config.Store.Kubernetes != nil || e.config.Receivers.Kubernetes != nil {
		var err error
		if client, namespace, err = kubernetesClient(); err != nil {
			return nil, nil, err
		}
	}
	var where receivers = staticReceivers(e.config.Receivers.Static)
	if e.config.Receivers.Kubernetes != nil {
		service, inNamespace := serviceAndNamespace(e.config.Receivers.Kubernetes.Service, namespace)
		pods := kube.NewPods(client, inNamespace, service)
		if err := pods.Watch(run); err != nil {
			return nil, nil, err
		}
		where = newKubernetesReceivers(pods, e.config, namespace)
	}
	if found, ok := foundReceiversOf(e.config); ok {
		e.running.Add(1)
		// uncaught: it only looks the receivers up and keeps the list, as
		// the send path's own lookups run with no catcher.
		go func() {
			defer e.running.Done()
			found.Follow(run, e.settings.Logger)
		}()
		where = found
	}
	if e.config.Store.Kubernetes != nil {
		if e.config.Store.Kubernetes.Namespace != "" {
			namespace = e.config.Store.Kubernetes.Namespace
		}
		kept, err := kubernetesStore(client, e.settings.ID, namespace)
		return kept, where, err
	}
	if e.config.Store.S3 != nil {
		kept, err := s3Store(e.config.Store.S3, os.Getenv)
		return kept, where, err
	}
	if e.config.Store.Folder != nil {
		kept, err := folderStore(e.config.Store.Folder)
		return kept, where, err
	}
	disk, err := e.openDisk(ctx, host, "ring")
	if err != nil {
		return nil, nil, err
	}
	kept, err := openDiskStore(ctx, disk)
	if err != nil {
		return nil, nil, errors.Join(err, disk.Close(ctx))
	}
	e.disk = disk
	return kept, where, nil
}

// openDisk opens a client of the storage extension queue.storage names:
// the shard queues' one, and the in_memory store's one.
func (e *ringExporter) openDisk(ctx context.Context, host component.Host, name string) (storage.Client, error) {
	id := component.ID(e.config.Queue.Storage)
	extension, ok := host.GetExtensions()[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrStorageNotFound, id)
	}
	storageExtension, ok := extension.(storage.Extension)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotAStorage, id)
	}
	return storageExtension.GetClient(ctx, component.KindExporter, e.settings.ID, name)
}

// closeStore closes the in_memory store's storage, if it is open.
func (e *ringExporter) closeStore(ctx context.Context) error {
	if e.disk == nil {
		return nil
	}
	err := e.disk.Close(ctx)
	e.disk = nil
	return err
}

// follow uses each ring the store holds, until the watch closes. At each,
// the transport closes what it holds for receivers in neither ring and no
// longer wanted, which the proposer calls before they join. A ring with a
// new shard count is used only once every queued part is refiled by it;
// a refile the disk refuses is tried again each second.
func (e *ringExporter) follow(run context.Context, watch <-chan store.State, sender transport, where receivers) {
	defer e.running.Done()
	for state := range watch {
		sender.keepOnly(slices.Concat(state.Receivers, state.NextReceivers, where.Wanted()))
		// A version kept alone by an older build has no receivers, and a
		// ring an older build wrote has no shard count; a count over
		// store.MaxShards was written by mistake: no ring until the
		// proposer writes one.
		owners, err := ring.New(state.Receivers)
		if err != nil || !store.ValidShards(state.Shards) {
			continue
		}
		for err := e.use(run, state, owners); err != nil; err = e.use(run, state, owners) {
			e.settings.Logger.Error("the queues cannot be refiled by the new shard count; nothing is sent until they are", zap.Int("shards", state.Shards), zap.Error(err))
			select {
			case <-run.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

// use refiles every lane's queues by the ring's shard count, then makes
// the ring the one in use and starts a sender for each new shard.
func (e *ringExporter) use(run context.Context, state store.State, owners ring.Ring) error {
	e.filing.Lock()
	defer e.filing.Unlock()
	for _, l := range e.lanes {
		if l.queues().Settled(state.Shards) {
			continue
		}
		e.setRefiling(true)
		dropped, deletedKept, err := l.queues().Refile(run, state.Shards, l.split)
		if dropped > 0 {
			e.settings.Logger.Warn("dropped queued parts that cannot be read", zap.String("signal", l.name()), zap.Int("parts", dropped))
		}
		if deletedKept > 0 {
			e.settings.Logger.Info("deleted the kept parts, as a new shard count keeps none; the next replays hold only parts not yet delivered", zap.String("signal", l.name()), zap.Int("parts", deletedKept))
		}
		if err != nil {
			return err
		}
	}
	e.ringLock.Lock()
	defer e.ringLock.Unlock()
	e.owners, e.version, e.shards, e.refiling = owners, state.Current, state.Shards, false
	close(e.changed)
	close(e.ringChanged)
	e.changed, e.ringChanged = make(chan struct{}), make(chan struct{})
	for ; e.senders < state.Shards; e.senders++ {
		for _, l := range e.lanes {
			e.running.Add(1)
			// uncaught: it only reads its queue and sends, as the send path
			// does with no catcher.
			go e.send(run, l, e.senders)
		}
	}
	return nil
}

func (e *ringExporter) setRefiling(refiling bool) {
	e.ringLock.Lock()
	defer e.ringLock.Unlock()
	e.refiling = refiling
}

// send delivers a shard's queue, oldest first, to the shard's owner in the
// ring in use, with that ring's version (spec rule 4). A part leaves the
// disk only once its owner took it; anything else is tried again, for
// ever, the first time soon, as a 503 during a ring change lasts about as
// long as the change.
func (e *ringExporter) send(run context.Context, l lane, shard int) {
	defer e.running.Done()
	added := l.queues().Added(shard)
	wait := newBackoff()
	var cursor replayCursor
	for {
		changed, delivered, err := e.sendHead(run, l, shard, &cursor)
		if delivered {
			wait.reset()
			continue
		}
		var retry <-chan time.Time
		if err != nil {
			after := wait.next()
			e.settings.Logger.Info("sending failed; the part stays queued and is sent again", zap.String("signal", l.name()), zap.Int("shard", shard), zap.Duration("after", after), zap.Error(err))
			retry = time.After(after)
		}
		select {
		case <-run.Done():
			return
		case <-added:
		case <-changed:
		case <-retry:
		}
	}
}

// sendHead sends the head of a shard's queue once, or with a retention,
// while the shard's owner or its start token is not the one the shard last
// finished a replay to, the next kept part of a replay (decision 36).
// delivered says the owner took it; an error says to try again later;
// neither says there is nothing to send until parts come, the ring changes
// or the owner's start token is learned. A part that cannot be read is
// dropped, as sending it again would fail again. A send under way when the
// exporter stops is let finish, within its own timeout, so the owner does
// not get it twice after a restart.
func (e *ringExporter) sendHead(run context.Context, l lane, shard int, cursor *replayCursor) (changed <-chan struct{}, delivered bool, err error) {
	ctx := context.WithoutCancel(run)
	e.filing.RLock()
	defer e.filing.RUnlock()
	e.ringLock.RLock()
	owners, version, shards, refiling, tokens := e.owners, e.version, e.shards, e.refiling, e.tokens
	changed = e.changed
	e.ringLock.RUnlock()
	if shard >= shards || refiling {
		return changed, false, nil
	}
	owner := owners.ShardOwner(shard)
	token := ""
	if e.keepsParts() {
		var known bool
		if token, known = tokens[owner]; !known {
			return changed, false, nil
		}
		if target := replayTarget(owner, token); target != l.queues().ReplayedTo(shard) {
			delivered, err = e.replayNext(ctx, l, shard, cursor, target, owner, version, token)
			return changed, delivered, err
		}
	}
	item, ok, err := l.queues().Head(ctx, shard)
	if !ok {
		return changed, false, err
	}
	if err == nil {
		err = l.deliver(ctx, item.Data, owner, version, token, "")
	}
	if errors.Is(err, shardqueue.ErrUnreadable) {
		e.settings.Logger.Warn("dropped a queued part that cannot be read", zap.String("signal", l.name()), zap.Int("shard", shard), zap.Error(err))
		err = nil
	}
	if err != nil {
		return changed, false, err
	}
	if e.keepsParts() {
		err = l.queues().Keep(ctx, shard, time.Now())
	} else {
		err = l.queues().Remove(ctx, shard)
	}
	return changed, err == nil, err
}

// propose bids for the proposer role, and while it holds it runs a round
// every 2 seconds, or at once after a round that wrote the store. A new
// role starts a new proposer, which learns the receivers afresh.
func (e *ringExporter) propose(run context.Context, s ringStore, fenced fencing) {
	defer e.running.Done()
	ticker := time.NewTicker(proposer.Interval)
	defer ticker.Stop()
	for {
		// It fails when run ends; a Kubernetes store also refuses a sender
		// without a host name, which then leaves the role to the others.
		// A lease it cannot read or write, as for a missing permission, is
		// logged once until the failure changes (review Q2, Peter,
		// 2026-12-17).
		role, err := s.BecomeProposer(run, func(err error) {
			e.settings.Logger.Warn("cannot reach the proposer lease; this sender keeps trying, and cannot change the ring until it can", zap.Error(err))
		})
		if err != nil {
			return
		}
		rounds := proposer.New(s, fenced, e.config.Shards)
		for role.Err() == nil {
			wrote, err := rounds.Round(role, time.Now())
			if err != nil && role.Err() == nil {
				e.settings.Logger.Warn("a ring change round failed; the next round tries again", zap.Error(err))
			}
			if wrote {
				continue
			}
			select {
			case <-role.Done():
			case <-ticker.C:
			}
		}
	}
}

// shutdown, the last time, stops following the ring and proposing, closes
// the client and the in_memory store's storage, and lets the factory
// forget this exporter.
func (e *ringExporter) shutdown(ctx context.Context) error {
	e.lock.Lock()
	defer e.lock.Unlock()
	if e.users == 0 {
		return nil
	}
	e.users--
	if e.users > 0 {
		return nil
	}
	e.forget()
	e.telemetry.Shutdown()
	e.stop()
	e.running.Wait()
	return errors.Join(e.transport.close(), e.closeStore(ctx), e.closeQueues(ctx))
}

// The push functions queue a batch on disk, split by shard, before the
// Collector answers its client: all of it, or nothing and an error the
// client retries, such as a full shard queue.
func (e *ringExporter) pushTraces(ctx context.Context, traces ptrace.Traces) error {
	return queue(ctx, e, e.traces, traces)
}

func (e *ringExporter) pushMetrics(ctx context.Context, metrics pmetric.Metrics) error {
	return queue(ctx, e, e.metrics, metrics)
}

func (e *ringExporter) pushLogs(ctx context.Context, logs plog.Logs) error {
	return queue(ctx, e, e.logs, logs)
}

func (e *ringExporter) pushProfiles(ctx context.Context, profiles pprofile.Profiles) error {
	return queue(ctx, e, e.profiles, profiles)
}

// queue adds a batch to a lane, split by the shard count of the ring in
// use; before the first ring, by the count the queued parts are filed by,
// else by the shards setting. A ring with another count refiles them.
func queue[T any](ctx context.Context, e *ringExporter, l *signalLane[T], batch T) error {
	e.filing.RLock()
	defer e.filing.RUnlock()
	e.ringLock.RLock()
	shards := e.shards
	e.ringLock.RUnlock()
	if shards == 0 {
		shards = cmp.Or(l.queues().FiledBy(), e.config.Shards)
	}
	return l.add(ctx, batch, shards)
}
