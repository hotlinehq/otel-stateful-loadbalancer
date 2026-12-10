package statefulloadbalancingexporter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configcompression"
	"go.opentelemetry.io/collector/config/configgrpc"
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

// protocolGRPC is OTLP over gRPC.
const protocolGRPC = "grpc"

// grpcTransport is OTLP over gRPC: one connection per receiver, the
// version in the call's metadata. Only an OK answer counts as delivered.
type grpcTransport struct {
	connections map[string]*grpc.ClientConn
	// versionHeader is a metadata name: always small letters.
	versionHeader string
	timeout       time.Duration
}

func newGRPCTransport(ctx context.Context, host component.Host, telemetry component.TelemetrySettings, config *Config) (*grpcTransport, error) {
	t := &grpcTransport{
		connections:   map[string]*grpc.ClientConn{},
		versionHeader: strings.ToLower(config.VersionHeader),
		timeout:       config.Timeout,
	}
	for _, address := range config.Receivers.Static {
		if !isHostAndPort(address) {
			return nil, errors.Join(fmt.Errorf("%w: %q", ErrReceiverAddress, address), t.close())
		}
		settings := configgrpc.NewDefaultClientConfig()
		settings.Endpoint = address
		settings.TLS = config.TLS
		if config.Compression != compressNone {
			settings.Compression = config.Compression
		} else {
			settings.Compression = configcompression.Type("")
		}
		connection, err := settings.ToClientConn(ctx, host.GetExtensions(), telemetry)
		if err != nil {
			return nil, errors.Join(err, t.close())
		}
		t.connections[address] = connection
	}
	return t, nil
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

// call gives a context for one export: the ring's version in its
// metadata, and the per request timeout.
func (t *grpcTransport) call(ctx context.Context, version ring.Version) (context.Context, context.CancelFunc) {
	ctx = metadata.AppendToOutgoingContext(ctx, t.versionHeader, strconv.FormatUint(uint64(version), 10))
	return context.WithTimeout(ctx, t.timeout)
}

func (t *grpcTransport) sendTraces(ctx context.Context, owner string, version ring.Version, part ptrace.Traces) error {
	ctx, cancel := t.call(ctx, version)
	defer cancel()
	_, err := ptraceotlp.NewGRPCClient(t.connections[owner]).Export(ctx, ptraceotlp.NewExportRequestFromTraces(part))
	return err
}

func (t *grpcTransport) sendMetrics(ctx context.Context, owner string, version ring.Version, part pmetric.Metrics) error {
	ctx, cancel := t.call(ctx, version)
	defer cancel()
	_, err := pmetricotlp.NewGRPCClient(t.connections[owner]).Export(ctx, pmetricotlp.NewExportRequestFromMetrics(part))
	return err
}

func (t *grpcTransport) sendLogs(ctx context.Context, owner string, version ring.Version, part plog.Logs) error {
	ctx, cancel := t.call(ctx, version)
	defer cancel()
	_, err := plogotlp.NewGRPCClient(t.connections[owner]).Export(ctx, plogotlp.NewExportRequestFromLogs(part))
	return err
}

func (t *grpcTransport) sendProfiles(ctx context.Context, owner string, version ring.Version, part pprofile.Profiles) error {
	ctx, cancel := t.call(ctx, version)
	defer cancel()
	_, err := pprofileotlp.NewGRPCClient(t.connections[owner]).Export(ctx, pprofileotlp.NewExportRequestFromProfiles(part))
	return err
}

func (t *grpcTransport) close() error {
	var errs []error
	for _, connection := range t.connections {
		errs = append(errs, connection.Close())
	}
	return errors.Join(errs...)
}
