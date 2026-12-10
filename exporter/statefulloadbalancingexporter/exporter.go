package statefulloadbalancingexporter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

var (
	// ErrReceiverAddress refuses to start with a receiver address that is
	// not an http or https URL with a host.
	ErrReceiverAddress = errors.New("receivers: not an http or https address with a host and without a user name")
	// ErrStorageNotFound refuses to start when no extension has the name in
	// queue.storage.
	ErrStorageNotFound = errors.New("queue.storage: the storage extension is not in the Collector's extensions")
	// ErrNotAStorage refuses to start when the extension named in
	// queue.storage cannot store anything.
	ErrNotAStorage = errors.New("queue.storage: the extension is not a storage extension")
	// ErrStoredVersion refuses to start when the ring version kept on disk
	// is not a version: guessing could go below what the receivers hold.
	ErrStoredVersion = errors.New("the ring version kept on disk is not a version")
	// errNotDelivered keeps a part a receiver did not answer with 200.
	errNotDelivered = errors.New("not delivered")
)

// The OTLP over HTTP path of each signal.
const (
	pathTraces  = "/v1/traces"
	pathMetrics = "/v1/metrics"
	pathLogs    = "/v1/logs"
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
	keys     keys
	// forget takes this exporter out of its factory's list after the last
	// shutdown, so a Collector that reloads its config starts a new one.
	forget func()

	lock    sync.Mutex
	users   int
	client  *http.Client
	stored  storage.Client
	owners  ring.Ring
	version ring.Version
	// targets is each receiver's address, read once at start.
	targets map[string]*url.URL
}

func newRingExporter(config *Config, settings exporter.Settings, forget func()) *ringExporter {
	return &ringExporter{config: config, settings: settings, keys: keys(config.RoutingKey), forget: forget}
}

// start, the first time, builds the ring from the static receivers, makes
// the HTTP client, and takes the next version after the one kept on disk.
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
	targets, err := parseTargets(e.config.Receivers.Static)
	if err != nil {
		return err
	}
	owners, err := ring.New(e.config.Receivers.Static)
	if err != nil {
		return fmt.Errorf("receivers: %w", err)
	}
	client := confighttp.NewDefaultClientConfig()
	client.Timeout = e.config.Timeout
	client.Compression = e.config.Compression
	client.TLS = e.config.TLS
	e.client, err = client.ToClient(ctx, host.GetExtensions(), e.settings.TelemetrySettings)
	if err != nil {
		return err
	}
	// A redirect would send data to an address that is not on the ring.
	// The 3xx answer is kept, so the part counts as not delivered.
	e.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	stored, version, err := e.nextVersion(ctx, host)
	if err != nil {
		return err
	}
	e.targets, e.owners, e.stored, e.version = targets, owners, stored, version
	return nil
}

func parseTargets(addresses []string) (map[string]*url.URL, error) {
	targets := map[string]*url.URL{}
	for _, address := range addresses {
		target, err := url.Parse(address)
		// A user name or password would show in every error, and in the
		// ring: changing the password would move keys.
		if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.User != nil {
			return nil, fmt.Errorf("%w: %q", ErrReceiverAddress, address)
		}
		targets[address] = target
	}
	return targets, nil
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

// shutdown, the last time, closes the version's storage and lets the
// factory forget this exporter.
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
	return e.stored.Close(ctx)
}

func (e *ringExporter) pushTraces(ctx context.Context, traces ptrace.Traces) error {
	failed := ptrace.NewTraces()
	var errs []error
	for owner, part := range splitTraces(traces, e.keys, e.owners) {
		// Marshalling data the Collector already holds cannot fail.
		body, _ := (&ptrace.ProtoMarshaler{}).MarshalTraces(part)
		if err := e.send(ctx, owner, pathTraces, body); err != nil {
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
	for owner, part := range splitMetrics(metrics, e.keys, e.owners) {
		body, _ := (&pmetric.ProtoMarshaler{}).MarshalMetrics(part)
		if err := e.send(ctx, owner, pathMetrics, body); err != nil {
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
	for owner, part := range splitLogs(logs, e.keys, e.owners) {
		body, _ := (&plog.ProtoMarshaler{}).MarshalLogs(part)
		if err := e.send(ctx, owner, pathLogs, body); err != nil {
			errs = append(errs, err)
			part.ResourceLogs().MoveAndAppendTo(failed.ResourceLogs())
		}
	}
	if len(errs) > 0 {
		return consumererror.NewLogs(errors.Join(errs...), failed)
	}
	return nil
}

// send posts one part to its owner with the ring's version. Only a 200
// counts as delivered.
func (e *ringExporter) send(ctx context.Context, owner, path string, body []byte) error {
	// The path starts with a slash, so a slash at the end of the address
	// goes, to keep one between them.
	target := *e.targets[owner]
	target.Path = strings.TrimSuffix(target.Path, "/") + path
	target.RawPath = ""
	// A constant method and an empty address cannot fail; the address was
	// read at start. NewRequest also lets the client send the body again
	// on a connection the receiver closed.
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "", bytes.NewReader(body))
	request.URL = &target
	request.Host = target.Host
	request.Header.Set("Content-Type", "application/x-protobuf")
	request.Header.Set(e.config.VersionHeader, strconv.FormatUint(uint64(e.version), 10))
	reply, err := e.client.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = reply.Body.Close() }()
	_, _ = io.Copy(io.Discard, reply.Body)
	if reply.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: %s answered %d", errNotDelivered, owner, reply.StatusCode)
	}
	return nil
}
