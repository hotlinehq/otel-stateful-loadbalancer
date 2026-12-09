// Package ringguardextension offers the receiver guard (package receiver of
// the core module) as a Collector extension: an HTTP server middleware that
// a Collector's OTLP receiver turns on in YAML, under protocols, http,
// middlewares (docs/work-plan.md, step 2).
package ringguardextension

import (
	"context"
	"net/http"

	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/extension/extensionmiddleware"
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
	return &ringGuard{guard: guard}, nil
}

// ringGuard is the extension: one guard, one floor and one start token
// for every server that lists it, since they are one receiver.
type ringGuard struct {
	guard *receiver.Guard
}

var _ extensionmiddleware.HTTPServer = (*ringGuard)(nil)

func (*ringGuard) Start(context.Context, component.Host) error { return nil }

func (*ringGuard) Shutdown(context.Context) error { return nil }

// GetHTTPHandler puts the guard in front of a server's handler.
func (r *ringGuard) GetHTTPHandler(context.Context) (extensionmiddleware.WrapHTTPHandlerFunc, error) {
	return func(_ context.Context, next http.Handler) (http.Handler, error) {
		return r.guard.Wrap(next), nil
	}, nil
}
