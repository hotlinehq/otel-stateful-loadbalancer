// Package statefulloadbalancingexporter is the Collector exporter that sends
// each routing key to its one owner, safe across ring changes
// (docs/spec.md; docs/work-plan.md, step 3).
package statefulloadbalancingexporter

import (
	"context"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

// NewFactory returns the factory the Collector builder lists.
func NewFactory() exporter.Factory {
	return exporter.NewFactory(
		component.MustNewType("stateful_loadbalancing"),
		defaultConfig,
		exporter.WithTraces(createTraces, component.StabilityLevelDevelopment),
		exporter.WithLogs(createLogs, component.StabilityLevelDevelopment),
	)
}

func createTraces(ctx context.Context, settings exporter.Settings, config component.Config) (exporter.Traces, error) {
	e := newRingExporter(config.(*Config), settings.TelemetrySettings, "/v1/traces")
	return exporterhelper.NewTraces(ctx, settings, config, e.pushTraces, e.options()...)
}

func createLogs(ctx context.Context, settings exporter.Settings, config component.Config) (exporter.Logs, error) {
	e := newRingExporter(config.(*Config), settings.TelemetrySettings, "/v1/logs")
	return exporterhelper.NewLogs(ctx, settings, config, e.pushLogs, e.options()...)
}

// options wrap the exporter in the Collector's queue on disk and its retry,
// which never gives up (spec rule 1). The first retry comes soon, as a 503
// during a ring change lasts about as long as the change.
func (e *ringExporter) options() []exporterhelper.Option {
	queue := exporterhelper.NewDefaultQueueConfig()
	queue.StorageID = configoptional.Some(e.config.Queue.Storage)
	retry := configretry.BackOffConfig{
		Enabled:             true,
		InitialInterval:     100 * time.Millisecond,
		RandomizationFactor: 0.5,
		Multiplier:          1.5,
		MaxInterval:         5 * time.Second,
		MaxElapsedTime:      0,
	}
	return []exporterhelper.Option{
		exporterhelper.WithStart(e.start),
		exporterhelper.WithShutdown(e.shutdown),
		exporterhelper.WithQueue(configoptional.Some(queue)),
		exporterhelper.WithRetry(retry),
		// Each request has its own timeout (Config.Timeout); a push sends
		// several, so it has none of its own.
		exporterhelper.WithTimeout(exporterhelper.TimeoutConfig{}),
		exporterhelper.WithCapabilities(consumer.Capabilities{MutatesData: false}),
	}
}
