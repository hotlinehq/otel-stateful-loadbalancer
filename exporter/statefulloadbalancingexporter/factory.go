// Package statefulloadbalancingexporter is the Collector exporter that sends
// each routing key to its one owner, safe across ring changes
// (docs/spec.md; docs/decisions/exporter.md).
package statefulloadbalancingexporter

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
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
		component.MustNewType("stateful_loadbalancing"),
		defaultConfig,
		xexporter.WithTraces(func(ctx context.Context, settings exporter.Settings, config component.Config) (exporter.Traces, error) {
			e := shared.get(settings, config.(*Config))
			return exporterhelper.NewTraces(ctx, settings, config, e.pushTraces, e.options()...)
		}, component.StabilityLevelDevelopment),
		xexporter.WithMetrics(func(ctx context.Context, settings exporter.Settings, config component.Config) (exporter.Metrics, error) {
			e := shared.get(settings, config.(*Config))
			return exporterhelper.NewMetrics(ctx, settings, config, e.pushMetrics, e.options()...)
		}, component.StabilityLevelDevelopment),
		xexporter.WithLogs(func(ctx context.Context, settings exporter.Settings, config component.Config) (exporter.Logs, error) {
			e := shared.get(settings, config.(*Config))
			return exporterhelper.NewLogs(ctx, settings, config, e.pushLogs, e.options()...)
		}, component.StabilityLevelDevelopment),
		// Profiles need the Collector's feature gate service.profilesSupport.
		xexporter.WithProfiles(func(ctx context.Context, settings exporter.Settings, config component.Config) (xexporter.Profiles, error) {
			e := shared.get(settings, config.(*Config))
			return xexporterhelper.NewProfiles(ctx, settings, config, e.pushProfiles, e.options()...)
		}, component.StabilityLevelDevelopment),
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
