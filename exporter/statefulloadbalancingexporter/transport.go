package statefulloadbalancingexporter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// transport sends one part to its owner with the ring's version, over one
// protocol (docs/decisions/exporter.md, decision 10). Only an answer of
// success counts as delivered.
type transport interface {
	sendTraces(ctx context.Context, owner string, version ring.Version, part ptrace.Traces) error
	sendMetrics(ctx context.Context, owner string, version ring.Version, part pmetric.Metrics) error
	sendLogs(ctx context.Context, owner string, version ring.Version, part plog.Logs) error
	sendProfiles(ctx context.Context, owner string, version ring.Version, part pprofile.Profiles) error
	close() error
}

// errNotDelivered keeps a part a receiver did not answer with 200.
var errNotDelivered = errors.New("not delivered")

// The OTLP over HTTP path of each signal.
const (
	pathTraces  = "/v1/traces"
	pathMetrics = "/v1/metrics"
	pathLogs    = "/v1/logs"
	// Profiles are still in development in OTLP, so their path says so.
	pathProfiles = "/v1development/profiles"
)

// httpTransport is OTLP over HTTP.
type httpTransport struct {
	client        *http.Client
	versionHeader string
	// targets is each receiver's address, read once at start.
	targets map[string]*url.URL
}

func newHTTPTransport(ctx context.Context, host component.Host, telemetry component.TelemetrySettings, config *Config) (*httpTransport, error) {
	targets := map[string]*url.URL{}
	for _, address := range config.Receivers.Static {
		target, err := url.Parse(address)
		// A user name or password would show in every error, and in the
		// ring: changing the password would move keys.
		if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.User != nil {
			return nil, fmt.Errorf("%w: %q", ErrReceiverAddress, address)
		}
		targets[address] = target
	}
	settings := confighttp.NewDefaultClientConfig()
	settings.Timeout = config.Timeout
	settings.Compression = config.Compression
	settings.TLS = config.TLS
	client, err := settings.ToClient(ctx, host.GetExtensions(), telemetry)
	if err != nil {
		return nil, err
	}
	// A redirect would send data to an address that is not on the ring.
	// The 3xx answer is kept, so the part counts as not delivered.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &httpTransport{client: client, versionHeader: config.VersionHeader, targets: targets}, nil
}

// Marshalling data the Collector already holds cannot fail.

func (t *httpTransport) sendTraces(ctx context.Context, owner string, version ring.Version, part ptrace.Traces) error {
	body, _ := (&ptrace.ProtoMarshaler{}).MarshalTraces(part)
	return t.post(ctx, owner, pathTraces, version, body)
}

func (t *httpTransport) sendMetrics(ctx context.Context, owner string, version ring.Version, part pmetric.Metrics) error {
	body, _ := (&pmetric.ProtoMarshaler{}).MarshalMetrics(part)
	return t.post(ctx, owner, pathMetrics, version, body)
}

func (t *httpTransport) sendLogs(ctx context.Context, owner string, version ring.Version, part plog.Logs) error {
	body, _ := (&plog.ProtoMarshaler{}).MarshalLogs(part)
	return t.post(ctx, owner, pathLogs, version, body)
}

func (t *httpTransport) sendProfiles(ctx context.Context, owner string, version ring.Version, part pprofile.Profiles) error {
	// Encoding a batch the exporter may change rewrites its resource and
	// scope attributes into its table, which would break the part if it
	// is sent again. A copy keeps the part as it was.
	unchanged := pprofile.NewProfiles()
	part.CopyTo(unchanged)
	body, _ := (&pprofile.ProtoMarshaler{}).MarshalProfiles(unchanged)
	return t.post(ctx, owner, pathProfiles, version, body)
}

func (t *httpTransport) post(ctx context.Context, owner, path string, version ring.Version, body []byte) error {
	// The path starts with a slash, so a slash at the end of the address
	// goes, to keep one between them.
	target := *t.targets[owner]
	target.Path = strings.TrimSuffix(target.Path, "/") + path
	target.RawPath = ""
	// A constant method and an empty address cannot fail; the address was
	// read at start. NewRequest also lets the client send the body again
	// on a connection the receiver closed.
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "", bytes.NewReader(body))
	request.URL = &target
	request.Host = target.Host
	request.Header.Set("Content-Type", "application/x-protobuf")
	request.Header.Set(t.versionHeader, strconv.FormatUint(uint64(version), 10))
	reply, err := t.client.Do(request)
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

func (t *httpTransport) close() error {
	t.client.CloseIdleConnections()
	return nil
}
