package statefulloadbalancingexporter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

var (
	// ErrStoreNotFound refuses to start when no extension has the name in
	// store.
	ErrStoreNotFound = errors.New("the store extension is not in the Collector's extensions")
	// ErrNotAStore refuses to start when the extension named in store
	// cannot be watched for the ring.
	ErrNotAStore = errors.New("the extension named in store is not a store")
	// errNotDelivered keeps a part a receiver did not answer with 200.
	errNotDelivered = errors.New("not delivered")
	// errNoRing keeps data while the store has no ring with receivers.
	errNoRing = errors.New("no ring yet: keeping the data")
)

// watcher is what the exporter needs of a store: the newest state, as it
// changes (store.Adapter.Watch).
type watcher interface {
	Watch(ctx context.Context) (<-chan store.State, error)
}

// ringInUse is the ring that picks owners and its version. They are one
// value, swapped together, so a part never carries another ring's version.
type ringInUse struct {
	owners  ring.Ring
	version ring.Version
}

// ringExporter sends each part of a batch to its owner in the ring in use.
// The Collector's queue and retry wrap it: a part not answered 200 comes
// back and is routed again with the ring of that moment.
type ringExporter struct {
	config   *Config
	settings component.TelemetrySettings
	keys     keys
	// path is the OTLP path of the signal, such as /v1/traces.
	path   string
	client *http.Client
	inUse  atomic.Pointer[ringInUse]

	stopWatching context.CancelFunc
	watching     sync.WaitGroup
}

func newRingExporter(config *Config, settings component.TelemetrySettings, path string) *ringExporter {
	return &ringExporter{config: config, settings: settings, keys: keysFor(config), path: path}
}

// start finds the store, makes the HTTP client and follows the ring.
func (e *ringExporter) start(ctx context.Context, host component.Host) error {
	extension, ok := host.GetExtensions()[e.config.Store]
	if !ok {
		return fmt.Errorf("%w: %s", ErrStoreNotFound, e.config.Store)
	}
	ringStore, ok := extension.(watcher)
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotAStore, e.config.Store)
	}
	client := confighttp.NewDefaultClientConfig()
	client.Timeout = e.config.Timeout
	client.Compression = e.config.Compression
	client.TLS = e.config.TLS
	var err error
	e.client, err = client.ToClient(ctx, host.GetExtensions(), e.settings)
	if err != nil {
		return err
	}
	// A redirect would send data to an address that is not on the ring.
	// The 3xx answer is kept, so the part counts as not delivered.
	e.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	watchCtx, stop := context.WithCancel(context.Background())
	states, err := ringStore.Watch(watchCtx)
	if err != nil {
		stop()
		return err
	}
	e.stopWatching = stop
	e.watching.Go(func() {
		for state := range states {
			e.follow(state)
		}
	})
	return nil
}

func (e *ringExporter) shutdown(context.Context) error {
	if e.stopWatching != nil {
		e.stopWatching()
		e.watching.Wait()
	}
	return nil
}

// follow takes the store's Current ring. Version 0 means no ring was
// ever written, and a version without receivers has no owners: in both
// cases data waits.
func (e *ringExporter) follow(state store.State) {
	owners, err := ring.New(state.Receivers)
	if err == nil && state.Current == 0 {
		err = errNoRing
	}
	if err != nil {
		e.settings.Logger.Info("no ring to send by yet", zap.Uint64("version", uint64(state.Current)), zap.Error(err))
		e.inUse.Store(nil)
		return
	}
	e.inUse.Store(&ringInUse{owners: owners, version: state.Current})
}

func (e *ringExporter) pushTraces(ctx context.Context, traces ptrace.Traces) error {
	inUse := e.inUse.Load()
	if inUse == nil {
		return errNoRing
	}
	failed := ptrace.NewTraces()
	var errs []error
	for owner, part := range splitTraces(traces, e.keys, inUse.owners) {
		// Marshalling data the Collector already holds cannot fail.
		body, _ := (&ptrace.ProtoMarshaler{}).MarshalTraces(part)
		if err := e.send(ctx, owner, body, inUse.version); err != nil {
			errs = append(errs, err)
			part.ResourceSpans().MoveAndAppendTo(failed.ResourceSpans())
		}
	}
	if len(errs) > 0 {
		// Only the failed parts are retried, routed again.
		return consumererror.NewTraces(errors.Join(errs...), failed)
	}
	return nil
}

func (e *ringExporter) pushLogs(ctx context.Context, logs plog.Logs) error {
	inUse := e.inUse.Load()
	if inUse == nil {
		return errNoRing
	}
	failed := plog.NewLogs()
	var errs []error
	for owner, part := range splitLogs(logs, e.keys, inUse.owners) {
		// Marshalling data the Collector already holds cannot fail.
		body, _ := (&plog.ProtoMarshaler{}).MarshalLogs(part)
		if err := e.send(ctx, owner, body, inUse.version); err != nil {
			errs = append(errs, err)
			part.ResourceLogs().MoveAndAppendTo(failed.ResourceLogs())
		}
	}
	if len(errs) > 0 {
		return consumererror.NewLogs(errors.Join(errs...), failed)
	}
	return nil
}

// send posts one part to its owner with the version of the ring that
// picked it. Only a 200 counts as delivered.
func (e *ringExporter) send(ctx context.Context, owner string, body []byte, version ring.Version) error {
	// The path starts with a slash, so a slash at the end of the address
	// goes, to keep one between them.
	address := strings.TrimSuffix(owner, "/") + e.path
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/x-protobuf")
	request.Header.Set(e.config.VersionHeader, strconv.FormatUint(uint64(version), 10))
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
