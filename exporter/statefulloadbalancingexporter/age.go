package statefulloadbalancingexporter

import (
	"context"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/metadata"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// startGauge reports the age of the oldest queued record of each shard
// with the Collector's own telemetry (decision 33). A builder that fails
// registers nothing.
func (e *ringExporter) startGauge() error {
	telemetry, err := metadata.NewTelemetryBuilder(e.settings.TelemetrySettings)
	if err == nil {
		err = telemetry.RegisterStatefulloadbalancerOldestRecordAgeCallback(func(ctx context.Context, observer metric.Float64Observer) error {
			e.observeAges(ctx, observer, time.Now())
			return nil
		})
	}
	e.telemetry = telemetry
	return err
}

// observeAges gives one point per shard of each signal that ever queued
// data: now less the oldest timestamp of the item at the head of the
// shard's queue, read from disk alone. It is zero when the queue is empty,
// when none of the head's records has a time, and for a time to come.
// Before the first ring no shard has an owner, and nothing is reported.
func (e *ringExporter) observeAges(ctx context.Context, observer metric.Float64Observer, now time.Time) {
	e.ringLock.RLock()
	owners, shards := e.owners, e.shards
	e.ringLock.RUnlock()
	for shard := range shards {
		where := serverAttributes(owners, shard)
		for _, l := range e.lanes {
			if l.queues().FiledBy() == 0 {
				continue
			}
			// A head that cannot be read reads as zero: its sender drops
			// it, and the next reading sees the item after it.
			item, _, _ := l.queues().Head(ctx, shard)
			age := 0.0
			if !item.Oldest.IsZero() {
				age = max(0, now.Sub(item.Oldest).Seconds())
			}
			observer.Observe(age, metric.WithAttributes(append(where,
				attribute.String("otelcol.signal", l.name()),
				attribute.Int("statefulloadbalancer.shard", shard),
			)...))
		}
	}
}

// serverAttributes names a shard's owner as OpenTelemetry names a server:
// the host and port of its ring name, a URL or host:port, or the name
// alone when it has no port, as a Kubernetes pod's.
func serverAttributes(owners ring.Ring, shard int) []attribute.KeyValue {
	name := owners.ShardOwner(shard)
	if target, err := url.Parse(name); err == nil && target.Host != "" {
		name = target.Host
	}
	host, port, err := net.SplitHostPort(name)
	number, notNumber := strconv.Atoi(port)
	if err != nil || notNumber != nil {
		return []attribute.KeyValue{attribute.String("server.address", name)}
	}
	return []attribute.KeyValue{attribute.String("server.address", host), attribute.Int("server.port", number)}
}
