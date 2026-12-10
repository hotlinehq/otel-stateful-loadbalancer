package statefulloadbalancingexporter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/consumer/consumererror/xconsumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/ptrace"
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
	// ErrStoredVersion refuses to start when the ring version kept on disk
	// is not a version: guessing could go below what the receivers hold.
	ErrStoredVersion = errors.New("the ring version kept on disk is not a version")
)

// versionKey is where the in_memory store keeps its version, in the
// queue's storage (docs/decisions/exporter.md, decision 12).
const versionKey = "version"

// ringExporter sends each part of a batch to its owner in the ring. One
// serves every pipeline that names it (decision 6): each pipeline starts
// and shuts it down, and only the first start and the last shutdown do
// the work. The Collector's queue and retry wrap it: a part not answered
// 200 comes back and is routed again.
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
	stored    storage.Client
	owners    ring.Ring
	version   ring.Version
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

// start, the first time, builds the ring from the static receivers, makes
// the client of the protocol, and takes the next version after the one
// kept on disk.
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
	owners, err := ring.New(e.config.Receivers.Static)
	if err != nil {
		return fmt.Errorf("receivers: %w", err)
	}
	var sender transport
	if e.config.Protocol == protocolGRPC {
		sender, err = newGRPCTransport(ctx, host, e.settings.TelemetrySettings, e.config)
	} else {
		sender, err = newHTTPTransport(ctx, host, e.settings.TelemetrySettings, e.config)
	}
	if err != nil {
		return err
	}
	stored, version, err := e.nextVersion(ctx, host)
	if err != nil {
		return errors.Join(err, sender.close())
	}
	e.transport, e.owners, e.stored, e.version = sender, owners, stored, version
	return nil
}

// nextVersion reads the version kept on disk and keeps the next one, so a
// restarted sender never sends below what the receivers already hold.
func (e *ringExporter) nextVersion(ctx context.Context, host component.Host) (storage.Client, ring.Version, error) {
	id := component.ID(e.config.Queue.Storage)
	extension, ok := host.GetExtensions()[id]
	if !ok {
		return nil, 0, fmt.Errorf("%w: %s", ErrStorageNotFound, id)
	}
	storageExtension, ok := extension.(storage.Extension)
	if !ok {
		return nil, 0, fmt.Errorf("%w: %s", ErrNotAStorage, id)
	}
	stored, err := storageExtension.GetClient(ctx, component.KindExporter, e.settings.ID, "ring")
	if err != nil {
		return nil, 0, err
	}
	version, err := e.keepNextVersion(ctx, stored)
	if err != nil {
		return nil, 0, errors.Join(err, stored.Close(ctx))
	}
	return stored, version, nil
}

func (*ringExporter) keepNextVersion(ctx context.Context, stored storage.Client) (ring.Version, error) {
	value, err := stored.Get(ctx, versionKey)
	if err != nil {
		return 0, err
	}
	var last ring.Version
	if len(value) > 0 {
		last, err = ring.ParseVersion(string(value))
		if err != nil {
			return 0, fmt.Errorf("%w: %w", ErrStoredVersion, err)
		}
	}
	if last == math.MaxUint64 {
		// The next would go back to 0, which every receiver refuses.
		return 0, fmt.Errorf("%w: %d is the largest", ErrStoredVersion, last)
	}
	next := last + 1
	if err := stored.Set(ctx, versionKey, []byte(strconv.FormatUint(uint64(next), 10))); err != nil {
		return 0, err
	}
	return next, nil
}

// shutdown, the last time, closes the client and the version's storage,
// and lets the factory forget this exporter.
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
	return errors.Join(e.transport.close(), e.stored.Close(ctx))
}

func (e *ringExporter) pushTraces(ctx context.Context, traces ptrace.Traces) error {
	failed := ptrace.NewTraces()
	var errs []error
	for owner, part := range splitTraces(traces, e.traceKeys, e.owners) {
		if err := e.transport.sendTraces(ctx, owner, e.version, part); err != nil {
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
	for owner, part := range splitMetrics(metrics, e.metricKeys, e.owners) {
		if err := e.transport.sendMetrics(ctx, owner, e.version, part); err != nil {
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
	for owner, part := range splitLogs(logs, e.logKeys, e.owners) {
		if err := e.transport.sendLogs(ctx, owner, e.version, part); err != nil {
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
	parts, err := splitProfiles(profiles, e.profileKeys, e.owners)
	if err != nil {
		return consumererror.NewPermanent(err)
	}
	failed := newProfilesTable()
	var errs []error
	for owner, part := range parts {
		if err := e.transport.sendProfiles(ctx, owner, e.version, part); err != nil {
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
