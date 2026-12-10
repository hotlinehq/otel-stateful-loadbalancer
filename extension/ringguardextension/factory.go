// Package ringguardextension offers the receiver guard (package receiver of
// the core module) as a Collector extension: an HTTP and gRPC server
// middleware that a Collector's OTLP receiver turns on in YAML, under
// protocols, http or grpc, middlewares (docs/work-plan.md, step 2;
// docs/decisions/exporter.md, decision 10).
package ringguardextension

import (
	"context"
	"net/http"

	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/extension/extensionmiddleware"
	"google.golang.org/grpc"
)

// NewFactory returns the factory the Collector builder lists.
func NewFactory() extension.Factory {
	return extension.NewFactory(
		component.MustNewType("ring_guard"),
		func() component.Config {
			return &Config{
				VersionHeader:    receiver.DefaultVersionHeader,
				StartTokenHeader: receiver.DefaultStartTokenHeader,
			}
		},
		create,
		component.StabilityLevelDevelopment,
	)
}

func create(_ context.Context, _ extension.Settings, cfg component.Config) (extension.Extension, error) {
	c := cfg.(*Config)
	guard, err := receiver.NewGuard(c.VersionHeader, c.StartTokenHeader)
	if err != nil {
		return nil, err
	}
	return &ringGuard{guard: guard, grpc: newGRPCGuard(guard, c.VersionHeader, c.StartTokenHeader)}, nil
}

// ringGuard is the extension: one guard, one floor and one start token
// for every server that lists it, HTTP or gRPC, since they are one
// receiver.
type ringGuard struct {
	guard *receiver.Guard
	grpc  grpcGuard
}

var (
	_ extensionmiddleware.HTTPServer = (*ringGuard)(nil)
	_ extensionmiddleware.GRPCServer = (*ringGuard)(nil)
)

func (*ringGuard) Start(context.Context, component.Host) error { return nil }

func (*ringGuard) Shutdown(context.Context) error { return nil }

// GetHTTPHandler puts the guard in front of a server's handler.
func (r *ringGuard) GetHTTPHandler(context.Context) (extensionmiddleware.WrapHTTPHandlerFunc, error) {
	return func(_ context.Context, next http.Handler) (http.Handler, error) {
		return r.guard.Wrap(next), nil
	}, nil
}

// GetGRPCServerOptions puts the guard in front of a gRPC server's calls.
func (r *ringGuard) GetGRPCServerOptions(context.Context) ([]grpc.ServerOption, error) {
	return []grpc.ServerOption{grpc.ChainUnaryInterceptor(r.grpc.intercept)}, nil
}
