package statefulloadbalancingexporter

import (
	"context"
	"fmt"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/shardqueue"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// lane is one signal's way through the exporter: its shard queues, how a
// queued part is split again by a new shard count, and how it is sent
// (decision 32).
type lane interface {
	// open reads the lane's shard queues from disk.
	open(ctx context.Context, disk shardqueue.Storage, limit int64) error
	name() string
	queues() *shardqueue.Queues
	// split files a queued part's bytes by a shard count, for a refile.
	split(data []byte, shards int) (map[int]shardqueue.Item, error)
	// deliver sends a queued part to its owner with the version of the
	// ring that picked the owner, and the owner's start token and the kind
	// of call, each unless "".
	deliver(ctx context.Context, data []byte, owner string, version ring.Version, token, callKind string) error
}

// signalLane is the lane of one signal whose data is of type T.
type signalLane[T any] struct {
	signal string
	held   *shardqueue.Queues
	// byShard splits a batch into its parts, by the shard of each record's
	// routing key.
	byShard   func(batch T, shardOf func(key []byte) int) (map[int]T, error)
	oldest    func(part T) time.Time
	marshal   func(part T) ([]byte, error)
	unmarshal func(data []byte) (T, error)
	send      func(ctx context.Context, owner string, version ring.Version, token, callKind string, part T) error
}

func (l *signalLane[T]) open(ctx context.Context, disk shardqueue.Storage, limit int64) error {
	queues, err := shardqueue.Open(ctx, disk, l.signal, limit)
	l.held = queues
	return err
}

func (l *signalLane[T]) name() string               { return l.signal }
func (l *signalLane[T]) queues() *shardqueue.Queues { return l.held }

// add queues a batch, split by shards, all or nothing.
func (l *signalLane[T]) add(ctx context.Context, batch T, shards int) error {
	items, err := l.file(batch, shards)
	if err != nil {
		return err
	}
	return l.held.Add(ctx, shards, items)
}

// file splits a batch by shards into queue items, each with the oldest
// timestamp of its records.
func (l *signalLane[T]) file(batch T, shards int) (map[int]shardqueue.Item, error) {
	parts, err := l.byShard(batch, func(key []byte) int { return ring.Shard(key, shards) })
	if err != nil {
		return nil, err
	}
	items := make(map[int]shardqueue.Item, len(parts))
	for shard, part := range parts {
		// Marshalling data that pdata built never fails.
		data, _ := l.marshal(part)
		items[shard] = shardqueue.Item{Oldest: l.oldest(part), Data: data}
	}
	return items, nil
}

func (l *signalLane[T]) split(data []byte, shards int) (map[int]shardqueue.Item, error) {
	batch, err := l.unmarshal(data)
	if err != nil {
		return nil, err
	}
	return l.file(batch, shards)
}

func (l *signalLane[T]) deliver(ctx context.Context, data []byte, owner string, version ring.Version, token, callKind string) error {
	part, err := l.unmarshal(data)
	if err != nil {
		// Sending it again would fail again: the sender drops it.
		return fmt.Errorf("%w: %w", shardqueue.ErrUnreadable, err)
	}
	return l.send(ctx, owner, version, token, callKind, part)
}

// earliest keeps the earliest timestamp it is given, skipping zero: a
// record with no time is left out of the age, never out of delivery.
type earliest pcommon.Timestamp

func (e *earliest) see(t pcommon.Timestamp) {
	if t != 0 && (*e == 0 || t < pcommon.Timestamp(*e)) {
		*e = earliest(t)
	}
}

func (e earliest) time() time.Time {
	if e == 0 {
		return time.Time{}
	}
	return pcommon.Timestamp(e).AsTime()
}

// oldestSpan is the earliest start of a span.
func oldestSpan(traces ptrace.Traces) time.Time {
	var oldest earliest
	for _, resource := range traces.ResourceSpans().All() {
		for _, scope := range resource.ScopeSpans().All() {
			for _, span := range scope.Spans().All() {
				oldest.see(span.StartTimestamp())
			}
		}
	}
	return oldest.time()
}

// oldestLog is the earliest time of a log record, or its observed time
// when it has none.
func oldestLog(logs plog.Logs) time.Time {
	var oldest earliest
	for _, resource := range logs.ResourceLogs().All() {
		for _, scope := range resource.ScopeLogs().All() {
			for _, record := range scope.LogRecords().All() {
				if record.Timestamp() != 0 {
					oldest.see(record.Timestamp())
					continue
				}
				oldest.see(record.ObservedTimestamp())
			}
		}
	}
	return oldest.time()
}

// oldestPoint is the earliest time of a metric data point, not the start
// of a cumulative series.
func oldestPoint(metrics pmetric.Metrics) time.Time {
	var oldest earliest
	for _, resource := range metrics.ResourceMetrics().All() {
		for _, scope := range resource.ScopeMetrics().All() {
			for _, metric := range scope.Metrics().All() {
				for _, t := range pointTimes(metric) {
					oldest.see(t)
				}
			}
		}
	}
	return oldest.time()
}

func pointTimes(metric pmetric.Metric) []pcommon.Timestamp {
	var times []pcommon.Timestamp
	switch metric.Type() {
	case pmetric.MetricTypeGauge:
		for _, p := range metric.Gauge().DataPoints().All() {
			times = append(times, p.Timestamp())
		}
	case pmetric.MetricTypeSum:
		for _, p := range metric.Sum().DataPoints().All() {
			times = append(times, p.Timestamp())
		}
	case pmetric.MetricTypeHistogram:
		for _, p := range metric.Histogram().DataPoints().All() {
			times = append(times, p.Timestamp())
		}
	case pmetric.MetricTypeExponentialHistogram:
		for _, p := range metric.ExponentialHistogram().DataPoints().All() {
			times = append(times, p.Timestamp())
		}
	case pmetric.MetricTypeSummary:
		for _, p := range metric.Summary().DataPoints().All() {
			times = append(times, p.Timestamp())
		}
	case pmetric.MetricTypeEmpty:
	}
	return times
}

// oldestProfile is the earliest time of a profile.
func oldestProfile(profiles pprofile.Profiles) time.Time {
	var oldest earliest
	for _, resource := range profiles.ResourceProfiles().All() {
		for _, scope := range resource.ScopeProfiles().All() {
			for _, profile := range scope.Profiles().All() {
				oldest.see(profile.Time())
			}
		}
	}
	return oldest.time()
}
