// Package statefulloadbalancingexporter is the Collector exporter that sends
// each routing key to its one owner, safe across ring changes
// (docs/spec.md; docs/decisions/exporter.md).
package statefulloadbalancingexporter

import (
	"context"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/metadata"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
	"go.opentelemetry.io/collector/exporter/xexporter"
)

// NewFactory returns the factory the Collector builder lists. It keeps one
// exporter per name in the config, shared by every pipeline that names it
// (docs/decisions/exporter.md, decision 6).
func NewFactory() exporter.Factory {
	shared := &sharedExporters{byID: map[component.ID]*ringExporter{}}
	return xexporter.NewFactory(
		metadata.Type,
		defaultConfig,
		xexporter.WithTraces(func(ctx context.Context, settings exporter.Settings, config component.Config) (exporter.Traces, error) {
			e := shared.get(settings, config.(*Config))
			return exporterhelper.NewTraces(ctx, settings, config, e.pushTraces, e.options()...)
		}, metadata.TracesStability),
		xexporter.WithMetrics(func(ctx context.Context, settings exporter.Settings, config component.Config) (exporter.Metrics, error) {
			e := shared.get(settings, config.(*Config))
			return exporterhelper.NewMetrics(ctx, settings, config, e.pushMetrics, e.options()...)
		}, metadata.MetricsStability),
		xexporter.WithLogs(func(ctx context.Context, settings exporter.Settings, config component.Config) (exporter.Logs, error) {
			e := shared.get(settings, config.(*Config))
			return exporterhelper.NewLogs(ctx, settings, config, e.pushLogs, e.options()...)
		}, metadata.LogsStability),
		// Profiles need the Collector's feature gate service.profilesSupport.
		xexporter.WithProfiles(func(ctx context.Context, settings exporter.Settings, config component.Config) (xexporter.Profiles, error) {
			e := shared.get(settings, config.(*Config))
			return xexporterhelper.NewProfiles(ctx, settings, config, e.pushProfiles, e.options()...)
		}, metadata.ProfilesStability),
	)
}

// sharedExporters is the one exporter of each name in the config.
type sharedExporters struct {
	lock sync.Mutex
	byID map[component.ID]*ringExporter
}

func (s *sharedExporters) get(settings exporter.Settings, config *Config) *ringExporter {
	s.lock.Lock()
	defer s.lock.Unlock()
	e, ok := s.byID[settings.ID]
	if !ok {
		e = newRingExporter(config, settings, func() { s.forget(settings.ID) })
		s.byID[settings.ID] = e
	}
	return e
}

func (s *sharedExporters) forget(id component.ID) {
	s.lock.Lock()
	defer s.lock.Unlock()
	delete(s.byID, id)
}

// options start and stop the exporter with each pipeline. The exporter
// keeps its own queue per shard and retries for ever (decision 32), so it
// takes neither the Collector's queue nor its retry.
func (e *ringExporter) options() []exporterhelper.Option {
	return []exporterhelper.Option{
		exporterhelper.WithStart(e.start),
		exporterhelper.WithShutdown(e.shutdown),
		// Each request has its own timeout (Config.Timeout); a push sends
		// several, so it has none of its own.
		exporterhelper.WithTimeout(exporterhelper.TimeoutConfig{}),
		exporterhelper.WithCapabilities(consumer.Capabilities{MutatesData: false}),
	}
}
