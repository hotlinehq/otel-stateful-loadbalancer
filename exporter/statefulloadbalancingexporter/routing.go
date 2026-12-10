package statefulloadbalancingexporter

import (
	"iter"
	"strings"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// The names that are a record's own fields, not attributes
// (docs/decisions/exporter.md, decision 8).
const (
	fieldTraceID     = "trace_id"
	fieldSpanName    = "span.name"
	fieldSpanKind    = "span.kind"
	fieldLogSeverity = "log.severity"
	fieldLogBody     = "log.body"
	fieldMetricName  = "metric.name"
)

// keys is the routing key's names, in order. Every record has exactly one
// key, so one record never goes to two owners.
type keys []string

// field gives a record's own field by name, if the record has it.
type field func(name string) (string, bool)

// ownOrDefault is a signal's routing key: its own list when it has one.
func ownOrDefault(own, fallback []string) keys {
	if own != nil {
		return own
	}
	return fallback
}

// of builds one record's key: for each name, the resource's attribute,
// else the scope's, else the record's field, else the record's
// attribute, written name=value|, or name=| when missing.
func (k keys) of(resource pcommon.Resource, scope pcommon.InstrumentationScope, fields field, attributes pcommon.Map) []byte {
	var key strings.Builder
	for _, name := range k {
		key.WriteString(name + "=" + valueOf(name, resource, scope, fields, attributes) + "|")
	}
	return []byte(key.String())
}

func valueOf(name string, resource pcommon.Resource, scope pcommon.InstrumentationScope, fields field, attributes pcommon.Map) string {
	if value, ok := resource.Attributes().Get(name); ok {
		return value.AsString()
	}
	if value, ok := scope.Attributes().Get(name); ok {
		return value.AsString()
	}
	if value, ok := fields(name); ok {
		return value
	}
	if value, ok := attributes.Get(name); ok {
		return value.AsString()
	}
	return ""
}

func traceIDField(id pcommon.TraceID) string {
	if id.IsEmpty() {
		return ""
	}
	return id.String()
}

func spanFields(span ptrace.Span) field {
	return func(name string) (string, bool) {
		switch name {
		case fieldTraceID:
			return traceIDField(span.TraceID()), true
		case fieldSpanName:
			return span.Name(), true
		case fieldSpanKind:
			return span.Kind().String(), true
		}
		return "", false
	}
}

func logFields(record plog.LogRecord) field {
	return func(name string) (string, bool) {
		switch name {
		case fieldTraceID:
			return traceIDField(record.TraceID()), true
		case fieldLogSeverity:
			return record.SeverityText(), true
		case fieldLogBody:
			return record.Body().AsString(), true
		}
		return "", false
	}
}

// noFields is a record with no fields of its own: a profile
// (docs/decisions/exporter.md, decision 13).
func noFields(string) (string, bool) { return "", false }

func metricFields(metric pmetric.Metric) field {
	return func(name string) (string, bool) {
		if name == fieldMetricName {
			return metric.Name(), true
		}
		return "", false
	}
}

// splitTraces puts each span into the part for its owner in owners,
// keeping its resource and scope.
func splitTraces(traces ptrace.Traces, k keys, owners ring.Ring) map[string]ptrace.Traces {
	parts := map[string]ptrace.Traces{}
	for _, resource := range traces.ResourceSpans().All() {
		for _, scope := range resource.ScopeSpans().All() {
			copies := map[string]ptrace.ScopeSpans{}
			for _, span := range scope.Spans().All() {
				owner := owners.Owner(k.of(resource.Resource(), scope.Scope(), spanFields(span), span.Attributes()))
				into, ok := copies[owner]
				if !ok {
					part, ok := parts[owner]
					if !ok {
						part = ptrace.NewTraces()
						parts[owner] = part
					}
					copiedResource := part.ResourceSpans().AppendEmpty()
					resource.Resource().CopyTo(copiedResource.Resource())
					copiedResource.SetSchemaUrl(resource.SchemaUrl())
					into = copiedResource.ScopeSpans().AppendEmpty()
					scope.Scope().CopyTo(into.Scope())
					into.SetSchemaUrl(scope.SchemaUrl())
					copies[owner] = into
				}
				span.CopyTo(into.Spans().AppendEmpty())
			}
		}
	}
	return parts
}

// splitLogs puts each log record into the part for its owner in owners,
// keeping its resource and scope.
func splitLogs(logs plog.Logs, k keys, owners ring.Ring) map[string]plog.Logs {
	parts := map[string]plog.Logs{}
	for _, resource := range logs.ResourceLogs().All() {
		for _, scope := range resource.ScopeLogs().All() {
			copies := map[string]plog.ScopeLogs{}
			for _, record := range scope.LogRecords().All() {
				owner := owners.Owner(k.of(resource.Resource(), scope.Scope(), logFields(record), record.Attributes()))
				into, ok := copies[owner]
				if !ok {
					part, ok := parts[owner]
					if !ok {
						part = plog.NewLogs()
						parts[owner] = part
					}
					copiedResource := part.ResourceLogs().AppendEmpty()
					resource.Resource().CopyTo(copiedResource.Resource())
					copiedResource.SetSchemaUrl(resource.SchemaUrl())
					into = copiedResource.ScopeLogs().AppendEmpty()
					scope.Scope().CopyTo(into.Scope())
					into.SetSchemaUrl(scope.SchemaUrl())
					copies[owner] = into
				}
				record.CopyTo(into.LogRecords().AppendEmpty())
			}
		}
	}
	return parts
}

// splitMetrics puts each data point into the part for its owner in owners,
// keeping its resource, scope and metric: a metric's points can go to
// different owners, as their attributes differ.
func splitMetrics(metrics pmetric.Metrics, k keys, owners ring.Ring) map[string]pmetric.Metrics {
	parts := map[string]pmetric.Metrics{}
	for _, resource := range metrics.ResourceMetrics().All() {
		for _, scope := range resource.ScopeMetrics().All() {
			scopes := map[string]pmetric.ScopeMetrics{}
			for _, metric := range scope.Metrics().All() {
				copies := map[string]pmetric.Metric{}
				// into gives the copy of this metric in owner's part, making
				// the part, the resource, the scope and the metric when new.
				into := func(attributes pcommon.Map) pmetric.Metric {
					owner := owners.Owner(k.of(resource.Resource(), scope.Scope(), metricFields(metric), attributes))
					if copied, ok := copies[owner]; ok {
						return copied
					}
					copiedScope, ok := scopes[owner]
					if !ok {
						part, ok := parts[owner]
						if !ok {
							part = pmetric.NewMetrics()
							parts[owner] = part
						}
						copiedResource := part.ResourceMetrics().AppendEmpty()
						resource.Resource().CopyTo(copiedResource.Resource())
						copiedResource.SetSchemaUrl(resource.SchemaUrl())
						copiedScope = copiedResource.ScopeMetrics().AppendEmpty()
						scope.Scope().CopyTo(copiedScope.Scope())
						copiedScope.SetSchemaUrl(scope.SchemaUrl())
						scopes[owner] = copiedScope
					}
					copied := copiedScope.Metrics().AppendEmpty()
					copyMetricWithoutPoints(metric, copied)
					copies[owner] = copied
					return copied
				}
				splitPoints(metric, into)
				if len(copies) == 0 && metric.Type() != pmetric.MetricTypeEmpty {
					// A metric with a type but no points still goes, to the
					// owner of its key without point attributes.
					into(pcommon.NewMap())
				}
			}
		}
	}
	return parts
}

// copyMetricWithoutPoints copies everything of a metric but its data
// points: name, description, unit, metadata, type and the type's settings.
func copyMetricWithoutPoints(from, to pmetric.Metric) {
	to.SetName(from.Name())
	to.SetDescription(from.Description())
	to.SetUnit(from.Unit())
	from.Metadata().CopyTo(to.Metadata())
	switch from.Type() {
	case pmetric.MetricTypeGauge:
		to.SetEmptyGauge()
	case pmetric.MetricTypeSum:
		to.SetEmptySum().SetAggregationTemporality(from.Sum().AggregationTemporality())
		to.Sum().SetIsMonotonic(from.Sum().IsMonotonic())
	case pmetric.MetricTypeHistogram:
		to.SetEmptyHistogram().SetAggregationTemporality(from.Histogram().AggregationTemporality())
	case pmetric.MetricTypeExponentialHistogram:
		to.SetEmptyExponentialHistogram().SetAggregationTemporality(from.ExponentialHistogram().AggregationTemporality())
	case pmetric.MetricTypeSummary:
		to.SetEmptySummary()
	case pmetric.MetricTypeEmpty:
	}
}

// splitPoints copies each data point of metric into the metric copy into
// picks for the point's attributes. A metric of no type has no points.
func splitPoints(metric pmetric.Metric, into func(pcommon.Map) pmetric.Metric) {
	switch metric.Type() {
	case pmetric.MetricTypeGauge:
		copyPoints(metric.Gauge().DataPoints().All(), into, func(m pmetric.Metric) pmetric.NumberDataPoint {
			return m.Gauge().DataPoints().AppendEmpty()
		})
	case pmetric.MetricTypeSum:
		copyPoints(metric.Sum().DataPoints().All(), into, func(m pmetric.Metric) pmetric.NumberDataPoint {
			return m.Sum().DataPoints().AppendEmpty()
		})
	case pmetric.MetricTypeHistogram:
		copyPoints(metric.Histogram().DataPoints().All(), into, func(m pmetric.Metric) pmetric.HistogramDataPoint {
			return m.Histogram().DataPoints().AppendEmpty()
		})
	case pmetric.MetricTypeExponentialHistogram:
		copyPoints(metric.ExponentialHistogram().DataPoints().All(), into, func(m pmetric.Metric) pmetric.ExponentialHistogramDataPoint {
			return m.ExponentialHistogram().DataPoints().AppendEmpty()
		})
	case pmetric.MetricTypeSummary:
		copyPoints(metric.Summary().DataPoints().All(), into, func(m pmetric.Metric) pmetric.SummaryDataPoint {
			return m.Summary().DataPoints().AppendEmpty()
		})
	case pmetric.MetricTypeEmpty:
	}
}

// point is what every kind of data point offers.
type point[P any] interface {
	Attributes() pcommon.Map
	CopyTo(dest P)
}

func copyPoints[P point[P]](points iter.Seq2[int, P], into func(pcommon.Map) pmetric.Metric, appendTo func(pmetric.Metric) P) {
	for _, p := range points {
		p.CopyTo(appendTo(into(p.Attributes())))
	}
}

// splitProfiles puts each profile, whole, into the part for its owner in
// owners, keeping its resource and scope (decision 13). Profiles point
// into their batch's table of texts, functions, places in the code and
// attributes; each part gets a table of only what its own profiles point
// to, so no receiver gets another owner's code. A profile that points
// outside the table is an error: the batch cannot be read.
func splitProfiles(profiles pprofile.Profiles, k keys, owners ring.Ring) (map[string]pprofile.Profiles, error) {
	table := profiles.Dictionary()
	parts := map[string]pprofile.Profiles{}
	copiers := map[string]*tableCopier{}
	for _, resource := range profiles.ResourceProfiles().All() {
		for _, scope := range resource.ScopeProfiles().All() {
			copies := map[string]pprofile.ScopeProfiles{}
			for _, profile := range scope.Profiles().All() {
				attributes, err := pprofile.FromAttributeIndices(table.AttributeTable(), profile, table)
				if err != nil {
					return nil, err
				}
				owner := owners.Owner(k.of(resource.Resource(), scope.Scope(), noFields, attributes))
				into, ok := copies[owner]
				if !ok {
					part, ok := parts[owner]
					if !ok {
						part = newProfilesTable()
						parts[owner] = part
						copiers[owner] = newTableCopier(table, part.Dictionary())
					}
					copiedResource := part.ResourceProfiles().AppendEmpty()
					resource.Resource().CopyTo(copiedResource.Resource())
					copiedResource.SetSchemaUrl(resource.SchemaUrl())
					into = copiedResource.ScopeProfiles().AppendEmpty()
					scope.Scope().CopyTo(into.Scope())
					into.SetSchemaUrl(scope.SchemaUrl())
					copies[owner] = into
				}
				copied := into.Profiles().AppendEmpty()
				profile.CopyTo(copied)
				if err := copiers[owner].profile(copied); err != nil {
					return nil, err
				}
			}
		}
	}
	return parts, nil
}

// newProfilesTable is an empty batch whose tables start with the empty
// entry OTLP requires first in each, so index 0 keeps meaning "none".
func newProfilesTable() pprofile.Profiles {
	profiles := pprofile.NewProfiles()
	table := profiles.Dictionary()
	table.StringTable().Append("")
	table.AttributeTable().AppendEmpty()
	table.StackTable().AppendEmpty()
	table.LocationTable().AppendEmpty()
	table.FunctionTable().AppendEmpty()
	table.MappingTable().AppendEmpty()
	table.LinkTable().AppendEmpty()
	return profiles
}
