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
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// transport sends one part to its owner with the ring's version, over one
// protocol (docs/decisions/exporter.md, decision 10). Only an answer of
// success counts as delivered. A data call carries the owner's start token
// when token is not "" (decision 38), and is marked with callKind, such as
// callReplay, when callKind is not "" (decision 39).
type transport interface {
	sendTraces(ctx context.Context, owner string, version ring.Version, token, callKind string, part ptrace.Traces) error
	sendMetrics(ctx context.Context, owner string, version ring.Version, token, callKind string, part pmetric.Metrics) error
	sendLogs(ctx context.Context, owner string, version ring.Version, token, callKind string, part plog.Logs) error
	sendProfiles(ctx context.Context, owner string, version ring.Version, token, callKind string, part pprofile.Profiles) error
	// fence sends owner an empty request at version, carrying its start
	// token or "": a fence call (docs/spec.md). fenced is a 200, and
	// startToken the token a closed receiver names in its answer. An error
	// means no answer came.
	fence(ctx context.Context, owner string, version ring.Version, token string) (fenced bool, startToken string, err error)
	// probe sends owner an empty request without the version: a probe
	// call, which the guard passes to the service. It carries token when
	// that is not "", and the guard then names its start token in the
	// answer, open or closed; else only while closed (decision 38). An
	// error means no answer came.
	probe(ctx context.Context, owner, token string) (startToken string, err error)
	// keepOnly closes what it holds open for any receiver not in owners,
	// so receivers that left do not pile up.
	keepOnly(owners []string)
	close() error
}

// addressOf gives where to reach a receiver named in the ring: for http a
// URL, for grpc host and port. Static receivers are named by their
// address; Kubernetes receivers by pod name, whose address can change.
type addressOf func(owner string) (string, error)

// The kinds of call, as the call kind header names them: the proposer's,
// and a sender's own probe, and a data call sent again (decision 39). A new
// data call carries none.
const (
	callProbe  = "probe"
	callFence  = "fence"
	callReplay = "replay"
)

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
	client         *http.Client
	versionHeader  string
	tokenHeader    string
	callKindHeader string
	addressOf      addressOf
}

// httpTarget reads a receiver's address. A user name or password would
// show in every error, and in a static ring: changing the password would
// move keys.
func httpTarget(address string) (*url.URL, error) {
	target, err := url.Parse(address)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.User != nil {
		return nil, fmt.Errorf("%w: %q", ErrReceiverAddress, address)
	}
	return target, nil
}

func newHTTPTransport(ctx context.Context, host component.Host, telemetry component.TelemetrySettings, config *Config, addressOf addressOf) (*httpTransport, error) {
	for _, address := range config.Receivers.Static {
		if _, err := httpTarget(address); err != nil {
			return nil, err
		}
	}
	// The http block holds the Collector's client settings; auth wraps the
	// whole client, so data, probe and fence calls all carry it.
	settings := *config.HTTP.Get()
	settings.Timeout = config.Timeout
	client, err := settings.ToClient(ctx, host.GetExtensions(), telemetry)
	if err != nil {
		return nil, err
	}
	// A redirect would send data to an address that is not on the ring.
	// The 3xx answer is kept, so the part counts as not delivered.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &httpTransport{
		client: client, versionHeader: config.VersionHeader, tokenHeader: config.StartTokenHeader,
		callKindHeader: config.CallKindHeader, addressOf: addressOf,
	}, nil
}

// Marshalling data the Collector already holds cannot fail.

func (t *httpTransport) sendTraces(ctx context.Context, owner string, version ring.Version, token, callKind string, part ptrace.Traces) error {
	body, _ := (&ptrace.ProtoMarshaler{}).MarshalTraces(part)
	return t.post(ctx, owner, pathTraces, version, token, callKind, body)
}

func (t *httpTransport) sendMetrics(ctx context.Context, owner string, version ring.Version, token, callKind string, part pmetric.Metrics) error {
	body, _ := (&pmetric.ProtoMarshaler{}).MarshalMetrics(part)
	return t.post(ctx, owner, pathMetrics, version, token, callKind, body)
}

func (t *httpTransport) sendLogs(ctx context.Context, owner string, version ring.Version, token, callKind string, part plog.Logs) error {
	body, _ := (&plog.ProtoMarshaler{}).MarshalLogs(part)
	return t.post(ctx, owner, pathLogs, version, token, callKind, body)
}

func (t *httpTransport) sendProfiles(ctx context.Context, owner string, version ring.Version, token, callKind string, part pprofile.Profiles) error {
	// Encoding a batch the exporter may change rewrites its resource and
	// scope attributes into its table, which would break the part if it
	// is sent again. A copy keeps the part as it was.
	unchanged := pprofile.NewProfiles()
	part.CopyTo(unchanged)
	body, _ := (&pprofile.ProtoMarshaler{}).MarshalProfiles(unchanged)
	return t.post(ctx, owner, pathProfiles, version, token, callKind, body)
}

func (t *httpTransport) post(ctx context.Context, owner, path string, version ring.Version, token, callKind string, body []byte) error {
	request, err := t.request(ctx, owner, path, body)
	if err != nil {
		return err
	}
	t.setVersion(request, version)
	t.setToken(request, token)
	if callKind != "" {
		request.Header.Set(t.callKindHeader, callKind)
	}
	status, _, err := t.do(request)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("%w: %s answered %d", errNotDelivered, owner, status)
	}
	return nil
}

// fence sends an empty traces request with the version.
func (t *httpTransport) fence(ctx context.Context, owner string, version ring.Version, token string) (bool, string, error) {
	request, err := t.emptyCall(ctx, owner, callFence)
	if err != nil {
		return false, "", err
	}
	t.setVersion(request, version)
	t.setToken(request, token)
	status, header, err := t.do(request)
	if err != nil {
		return false, "", err
	}
	return status == http.StatusOK, header.Get(t.tokenHeader), nil
}

// probe sends an empty traces request without the version, uncompressed
// as a fence call is. Any answer counts: the service's own answer to an
// empty export does not matter, only the guard's headers on it.
func (t *httpTransport) probe(ctx context.Context, owner, token string) (string, error) {
	request, err := t.emptyCall(ctx, owner, callProbe)
	if err != nil {
		return "", err
	}
	t.setToken(request, token)
	_, header, err := t.do(request)
	if err != nil {
		return "", err
	}
	return header.Get(t.tokenHeader), nil
}

// emptyCall makes an empty traces request of the proposer's, marked with
// its kind. It goes uncompressed: a packed empty body is not empty, and a
// guard that reads the body as it came would take the call for data.
func (t *httpTransport) emptyCall(ctx context.Context, owner, callKind string) (*http.Request, error) {
	request, err := t.request(ctx, owner, pathTraces, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Encoding", "identity")
	request.Header.Set(t.callKindHeader, callKind)
	return request, nil
}

// setVersion puts the ring's version in its header.
func (t *httpTransport) setVersion(request *http.Request, version ring.Version) {
	request.Header.Set(t.versionHeader, strconv.FormatUint(uint64(version), 10))
}

// setToken puts a start token in its header, unless it is "".
func (t *httpTransport) setToken(request *http.Request, token string) {
	if token != "" {
		request.Header.Set(t.tokenHeader, token)
	}
}

// request makes a request to owner's address.
func (t *httpTransport) request(ctx context.Context, owner, path string, body []byte) (*http.Request, error) {
	address, err := t.addressOf(owner)
	if err != nil {
		return nil, err
	}
	// A static ring member comes from the store, which may hold an
	// address that was never on the list checked at start.
	target, err := httpTarget(address)
	if err != nil {
		return nil, err
	}
	// The path starts with a slash, so a slash at the end of the address
	// goes, to keep one between them.
	target.Path = strings.TrimSuffix(target.Path, "/") + path
	target.RawPath = ""
	// A constant method and an empty address cannot fail. NewRequest also
	// lets the client send the body again on a connection the receiver
	// closed.
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "", bytes.NewReader(body))
	request.URL = target
	request.Host = target.Host
	request.Header.Set("Content-Type", "application/x-protobuf")
	return request, nil
}

// do sends a request and gives its answer's status and headers. It reads
// the answer to the end, so the connection can be used again.
func (t *httpTransport) do(request *http.Request) (int, http.Header, error) {
	reply, err := t.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = reply.Body.Close() }()
	_, _ = io.Copy(io.Discard, reply.Body)
	return reply.StatusCode, reply.Header, nil
}

// keepOnly closes the idle connections: the HTTP client keeps them per
// host, not per receiver, and opens new ones as needed.
func (t *httpTransport) keepOnly([]string) { t.client.CloseIdleConnections() }

func (t *httpTransport) close() error {
	t.client.CloseIdleConnections()
	return nil
}
