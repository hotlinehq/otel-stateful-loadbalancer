// Package statefulloadbalancingexporter is the Collector exporter that sends
// each routing key to its one owner, safe across ring changes
// (docs/spec.md). Until step 3 of docs/work-plan.md it only exists, so that
// the Collector builder and the image have a real component to build.
package statefulloadbalancingexporter

import (
	"context"
	"errors"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/exporter"
)

// ErrNotBuiltYet is returned when a Collector is configured to use the
// exporter before it is built. Refusing to start keeps data with the
// sender, where dropping it would break the spec's first rule.
var ErrNotBuiltYet = errors.New("stateful_loadbalancing exporter is not built yet (docs/work-plan.md, step 3)")

// Config is the exporter's settings. It has none yet.
type Config struct{}

// NewFactory returns the factory the Collector builder lists.
func NewFactory() exporter.Factory {
	return exporter.NewFactory(
		component.MustNewType("stateful_loadbalancing"),
		func() component.Config { return &Config{} },
		exporter.WithTraces(createTraces, component.StabilityLevelDevelopment),
		exporter.WithLogs(createLogs, component.StabilityLevelDevelopment),
	)
}

func createTraces(context.Context, exporter.Settings, component.Config) (exporter.Traces, error) {
	return nil, ErrNotBuiltYet
}

func createLogs(context.Context, exporter.Settings, component.Config) (exporter.Logs, error) {
	return nil, ErrNotBuiltYet
}
