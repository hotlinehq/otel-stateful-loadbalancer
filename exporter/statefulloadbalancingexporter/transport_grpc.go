package statefulloadbalancingexporter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/pprofile/pprofileotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// trialAddress is where the connection built at start to check the
// settings goes: the Collector's client connects at once, so it names a
// socket file that cannot exist, and no service ever sees it.
const trialAddress = "unix:///dev/null/no-such-socket"

// grpcTransport is OTLP over gRPC: one connection per receiver, the
// version in the call's metadata. Only an OK answer counts as delivered.
type grpcTransport struct {
	// versionHeader, tokenHeader and callKindHeader are metadata names:
	// always small letters.
	versionHeader  string
	tokenHeader    string
	callKindHeader string
	timeout        time.Duration
	addressOf      addressOf
	// dial opens a connection to an address; it connects on first use.
	dial func(address string) (*grpc.ClientConn, error)

	lock sync.Mutex
	// connections holds each receiver's connection and the address it
	// goes to; a receiver whose address changed gets a new one.
	connections map[string]connection
}

type connection struct {
	address string
	conn    *grpc.ClientConn
}

func newGRPCTransport(ctx context.Context, host component.Host, telemetry component.TelemetrySettings, config *Config, addressOf addressOf) (*grpcTransport, error) {
	for _, address := range config.Receivers.Static {
		if !isHostAndPort(address) {
			return nil, fmt.Errorf("%w: %q", ErrReceiverAddress, address)
		}
	}
	// The grpc block holds the Collector's client settings; auth goes on
	// each connection, so data, probe and fence calls all carry it.
	settings := *config.GRPC.Get()
	t := &grpcTransport{
		versionHeader:  strings.ToLower(config.VersionHeader),
		tokenHeader:    strings.ToLower(config.StartTokenHeader),
		callKindHeader: strings.ToLower(config.CallKindHeader),
		timeout:        config.Timeout,
		addressOf:      addressOf,
		dial: func(address string) (*grpc.ClientConn, error) {
			endpoint := settings
			endpoint.Endpoint = address
			// The context only carries the dial's telemetry: the connection
			// lives until close.
			return endpoint.ToClientConn(context.WithoutCancel(ctx), host.GetExtensions(), telemetry)
		},
		connections: map[string]connection{},
	}
	// Connections open later, as receivers come. One built now, and closed
	// unused, refuses at start what any would refuse: TLS settings that
	// cannot be loaded, a compression gRPC cannot use, a missing
	// authenticator.
	trial, err := t.dial(trialAddress)
	if err != nil {
		return nil, err
	}
	// Closing a connection the first time cannot fail.
	_ = trial.Close()
	// A static address gRPC cannot dial is refused now, not at each send.
	for _, address := range config.Receivers.Static {
		if _, err := t.connectionTo(address); err != nil {
			return nil, errors.Join(fmt.Errorf("%w: %w", ErrReceiverAddress, err), t.close())
		}
	}
	return t, nil
}

// connectionTo gives the connection to owner's address now, opening a new
// one, and closing the old, when the address changed. The address is read
// under the lock, so a call that read an older address cannot replace a
// newer connection.
func (t *grpcTransport) connectionTo(owner string) (*grpc.ClientConn, error) {
	t.lock.Lock()
	defer t.lock.Unlock()
	address, err := t.addressOf(owner)
	if err != nil {
		return nil, err
	}
	// A static or file ring member comes from the store, which may hold an
	// address that was never on the list checked at start, such as a
	// socket file gRPC would dial.
	if !isHostAndPort(address) {
		return nil, fmt.Errorf("%w: %q", ErrReceiverAddress, address)
	}
	if known, ok := t.connections[owner]; ok {
		if known.address == address {
			return known.conn, nil
		}
		_ = known.conn.Close()
		delete(t.connections, owner)
	}
	conn, err := t.dial(address)
	if err != nil {
		return nil, err
	}
	t.connections[owner] = connection{address: address, conn: conn}
	return conn, nil
}

// isHostAndPort says whether address is a host and a port number, the
// only address gRPC dials here. Splitting alone takes "https://receiver-0"
// for host "https" and port "//receiver-0".
func isHostAndPort(address string) bool {
	hostName, port, err := net.SplitHostPort(address)
	if err != nil || hostName == "" || strings.Contains(hostName, "/") {
		return false
	}
	number, err := strconv.ParseUint(port, 10, 16)
	return err == nil && number > 0
}

// export runs one export to owner's connection, with the ring's version
// in its metadata and the per request timeout.
func (t *grpcTransport) export(ctx context.Context, owner string, version ring.Version, token, callKind string, send func(context.Context, *grpc.ClientConn) error) error {
	ctx = metadata.AppendToOutgoingContext(ctx, t.versionHeader, strconv.FormatUint(uint64(version), 10))
	ctx = t.withToken(ctx, token)
	if callKind != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, t.callKindHeader, callKind)
	}
	return t.call(ctx, owner, send)
}

// withToken puts a start token in the call's metadata, unless it is "".
func (t *grpcTransport) withToken(ctx context.Context, token string) context.Context {
	if token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, t.tokenHeader, token)
}

// call runs one call to owner's connection with the per request timeout.
func (t *grpcTransport) call(ctx context.Context, owner string, send func(context.Context, *grpc.ClientConn) error) error {
	conn, err := t.connectionTo(owner)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	return send(ctx, conn)
}

func (t *grpcTransport) sendTraces(ctx context.Context, owner string, version ring.Version, token, callKind string, part ptrace.Traces) error {
	return t.export(ctx, owner, version, token, callKind, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(part))
		return err
	})
}

func (t *grpcTransport) sendMetrics(ctx context.Context, owner string, version ring.Version, token, callKind string, part pmetric.Metrics) error {
	return t.export(ctx, owner, version, token, callKind, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := pmetricotlp.NewGRPCClient(conn).Export(ctx, pmetricotlp.NewExportRequestFromMetrics(part))
		return err
	})
}

func (t *grpcTransport) sendLogs(ctx context.Context, owner string, version ring.Version, token, callKind string, part plog.Logs) error {
	return t.export(ctx, owner, version, token, callKind, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := plogotlp.NewGRPCClient(conn).Export(ctx, plogotlp.NewExportRequestFromLogs(part))
		return err
	})
}

func (t *grpcTransport) sendProfiles(ctx context.Context, owner string, version ring.Version, token, callKind string, part pprofile.Profiles) error {
	return t.export(ctx, owner, version, token, callKind, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := pprofileotlp.NewGRPCClient(conn).Export(ctx, pprofileotlp.NewExportRequestFromProfiles(part))
		return err
	})
}

// fence sends an empty traces export. The guard answers it with OK, or
// with an error that carries metadata of its own; an error without any
// means no receiver answered.
func (t *grpcTransport) fence(ctx context.Context, owner string, version ring.Version, token string) (bool, string, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, t.callKindHeader, callFence,
		t.versionHeader, strconv.FormatUint(uint64(version), 10))
	header, err := t.emptyExport(t.withToken(ctx, token), owner)
	startToken := firstValue(header, t.tokenHeader)
	if err != nil && startToken == "" {
		return false, "", err
	}
	return err == nil, startToken, nil
}

// probe sends an empty traces export without the version, with token
// unless it is "". The guard passes it to the service and names its floor,
// and its start token while closed or when the call carried one, in the
// answer's metadata. An error whose answer names neither means no guard
// answered.
func (t *grpcTransport) probe(ctx context.Context, owner, token string) (string, error) {
	ctx = t.withToken(metadata.AppendToOutgoingContext(ctx, t.callKindHeader, callProbe), token)
	header, err := t.emptyExport(ctx, owner)
	startToken := firstValue(header, t.tokenHeader)
	if err != nil && startToken == "" && len(header.Get(t.versionHeader)) == 0 {
		return "", err
	}
	return startToken, nil
}

// emptyExport sends an empty traces export and gives the answer's metadata.
func (t *grpcTransport) emptyExport(ctx context.Context, owner string) (metadata.MD, error) {
	var header metadata.MD
	err := t.call(ctx, owner, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequest(), grpc.Header(&header))
		return err
	})
	return header, err
}

// firstValue gives the first value of name in md, or "".
func firstValue(md metadata.MD, name string) string {
	if values := md.Get(name); len(values) > 0 {
		return values[0]
	}
	return ""
}

func (t *grpcTransport) keepOnly(owners []string) {
	t.lock.Lock()
	defer t.lock.Unlock()
	for owner, known := range t.connections {
		if !slices.Contains(owners, owner) {
			_ = known.conn.Close()
			delete(t.connections, owner)
		}
	}
}

func (t *grpcTransport) close() error {
	t.lock.Lock()
	defer t.lock.Unlock()
	var errs []error
	for _, known := range t.connections {
		errs = append(errs, known.conn.Close())
	}
	return errors.Join(errs...)
}
