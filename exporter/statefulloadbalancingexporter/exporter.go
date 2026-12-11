package statefulloadbalancingexporter

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/proposer"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
	redisstore "github.com/hotlinehq/otel-stateful-loadbalancer/store/redis"
	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/consumer/consumererror/xconsumererror"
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

// errNoRing keeps a batch that comes before the first ring: the queue
// sends it again once the proposer has written one.
var errNoRing = errors.New("no ring yet")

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
	// redis is the Redis store's client, closed at shutdown.
	redis *goredis.Client
	// stop ends the ring watch and the proposer; running waits for them.
	stop    context.CancelFunc
	running sync.WaitGroup

	ringLock sync.RWMutex
	owners   ring.Ring
	version  ring.Version
}

func newRingExporter(config *Config, settings exporter.Settings, forget func()) *ringExporter {
	routing := config.RoutingKey
	return &ringExporter{
		config: config, settings: settings, forget: forget,
		traceKeys:   ownOrDefault(routing.Traces, routing.Default),
		metricKeys:  ownOrDefault(routing.Metrics, routing.Default),
		logKeys:     ownOrDefault(routing.Logs, routing.Default),
		profileKeys: ownOrDefault(routing.Profiles, routing.Default),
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
	run, stop := context.WithCancel(context.Background())
	ringStore, where, err := e.open(ctx, run, host)
	if err != nil {
		stop()
		return err
	}
	var sender transport
	if e.config.Protocol == protocolGRPC {
		sender, err = newGRPCTransport(ctx, host, e.settings.TelemetrySettings, e.config, where.address)
	} else {
		sender, err = newHTTPTransport(ctx, host, e.settings.TelemetrySettings, e.config, where.address)
	}
	if err == nil {
		var watch <-chan store.State
		if watch, err = ringStore.Watch(run); err == nil {
			e.transport, e.stop = sender, stop
			e.running.Add(2)
			// uncaught: it only reads the store's states and swaps the ring.
			go e.follow(watch, sender, where)
			// uncaught: Round only reads and writes the store and sends fence
			// calls, as the send path does with no catcher.
			go e.propose(run, ringStore, fencing{receivers: where, transport: sender})
			return nil
		}
		err = errors.Join(err, sender.close())
	}
	stop()
	return errors.Join(err, e.closeStore(ctx))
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
	if e.config.Store.Redis != nil {
		client, err := redisClient(ctx, e.config.Store.Redis)
		if err != nil {
			return nil, nil, err
		}
		e.redis = client
		return redisstore.New(client, e.config.Store.Redis.Prefix+":"+storeName(e.settings.ID)), where, nil
	}
	disk, err := e.openDisk(ctx, host)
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

// openDisk opens the in_memory store's storage: the queue's.
func (e *ringExporter) openDisk(ctx context.Context, host component.Host) (storage.Client, error) {
	id := component.ID(e.config.Queue.Storage)
	extension, ok := host.GetExtensions()[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrStorageNotFound, id)
	}
	storageExtension, ok := extension.(storage.Extension)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotAStorage, id)
	}
	return storageExtension.GetClient(ctx, component.KindExporter, e.settings.ID, "ring")
}

// closeStore closes the in_memory store's storage or the Redis client,
// whichever is open.
func (e *ringExporter) closeStore(ctx context.Context) error {
	var err error
	if e.disk != nil {
		err = e.disk.Close(ctx)
		e.disk = nil
	}
	if e.redis != nil {
		err = e.redis.Close()
		e.redis = nil
	}
	return err
}

// follow uses each ring the store holds, until the watch closes. At each,
// the transport closes what it holds for receivers in neither ring and no
// longer wanted, which the proposer calls before they join.
func (e *ringExporter) follow(watch <-chan store.State, sender transport, where receivers) {
	defer e.running.Done()
	for state := range watch {
		sender.keepOnly(slices.Concat(state.Receivers, state.NextReceivers, where.Wanted()))
		// A version kept alone by an older build has no receivers: no ring
		// until the proposer writes one.
		owners, err := ring.New(state.Receivers)
		if err != nil {
			continue
		}
		e.ringLock.Lock()
		e.owners, e.version = owners, state.Current
		e.ringLock.Unlock()
	}
}

// ring gives the ring in use and its version, or errNoRing before the
// first.
func (e *ringExporter) ring() (ring.Ring, ring.Version, error) {
	e.ringLock.RLock()
	defer e.ringLock.RUnlock()
	if e.version == 0 {
		return ring.Ring{}, 0, errNoRing
	}
	return e.owners, e.version, nil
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
		role, err := s.BecomeProposer(run)
		if err != nil {
			return
		}
		rounds := proposer.New(s, fenced)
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
// the client and the store's storage or Redis client, and lets the factory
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
	e.stop()
	e.running.Wait()
	return errors.Join(e.transport.close(), e.closeStore(ctx))
}

func (e *ringExporter) pushTraces(ctx context.Context, traces ptrace.Traces) error {
	failed := ptrace.NewTraces()
	var errs []error
	owners, version, err := e.ring()
	if err != nil {
		return err
	}
	for owner, part := range splitTraces(traces, e.traceKeys, owners) {
		if err := e.transport.sendTraces(ctx, owner, version, part); err != nil {
			errs = append(errs, err)
			part.ResourceSpans().MoveAndAppendTo(failed.ResourceSpans())
		}
	}
	if len(errs) > 0 {
		// Only the failed parts are retried (decision 4).
		return consumererror.NewTraces(errors.Join(errs...), failed)
	}
	return nil
}

func (e *ringExporter) pushMetrics(ctx context.Context, metrics pmetric.Metrics) error {
	failed := pmetric.NewMetrics()
	var errs []error
	owners, version, err := e.ring()
	if err != nil {
		return err
	}
	for owner, part := range splitMetrics(metrics, e.metricKeys, owners) {
		if err := e.transport.sendMetrics(ctx, owner, version, part); err != nil {
			errs = append(errs, err)
			part.ResourceMetrics().MoveAndAppendTo(failed.ResourceMetrics())
		}
	}
	if len(errs) > 0 {
		return consumererror.NewMetrics(errors.Join(errs...), failed)
	}
	return nil
}

func (e *ringExporter) pushLogs(ctx context.Context, logs plog.Logs) error {
	failed := plog.NewLogs()
	var errs []error
	owners, version, err := e.ring()
	if err != nil {
		return err
	}
	for owner, part := range splitLogs(logs, e.logKeys, owners) {
		if err := e.transport.sendLogs(ctx, owner, version, part); err != nil {
			errs = append(errs, err)
			part.ResourceLogs().MoveAndAppendTo(failed.ResourceLogs())
		}
	}
	if len(errs) > 0 {
		return consumererror.NewLogs(errors.Join(errs...), failed)
	}
	return nil
}

// pushProfiles sends each profile to its owner. A batch that cannot be
// read is dropped: sending it again would fail again, forever.
func (e *ringExporter) pushProfiles(ctx context.Context, profiles pprofile.Profiles) error {
	owners, version, err := e.ring()
	if err != nil {
		return err
	}
	parts, err := splitProfiles(profiles, e.profileKeys, owners)
	if err != nil {
		return consumererror.NewPermanent(err)
	}
	failed := newProfilesTable()
	var errs []error
	for owner, part := range parts {
		if err := e.transport.sendProfiles(ctx, owner, version, part); err != nil {
			errs = append(errs, err)
			// The failed parts share one table again. Merging cannot fail:
			// splitProfiles built part with a table that holds all it
			// points to.
			_ = part.MergeTo(failed)
		}
	}
	if len(errs) > 0 {
		return xconsumererror.NewProfiles(errors.Join(errs...), failed)
	}
	return nil
}
