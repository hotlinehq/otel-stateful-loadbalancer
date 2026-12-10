package statefulloadbalancingexporter

import (
	"crypto/rand"
	"strings"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// Upstream's pseudo attributes: values that are fields of a record, not
// attributes.
const (
	pseudoSpanName    = "span.name"
	pseudoSpanKind    = "span.kind"
	pseudoLogSeverity = "log.severity"
	pseudoLogBody     = "log.body"
)

// keys gives each record its routing key: one key per record, so a record
// never goes to two owners (docs/decisions/exporter.md, decision 3).
type keys struct {
	// byTraceID keys a record by its trace ID; otherwise by attributes.
	byTraceID  bool
	attributes []string
}

func keysFor(c *Config) keys {
	switch c.RoutingKey {
	case routeByTraceID:
		return keys{byTraceID: true}
	case routeByService:
		return keys{attributes: []string{"service.name"}}
	default:
		return keys{attributes: c.RoutingAttributes}
	}
}

func (k keys) span(resource pcommon.Resource, scope pcommon.InstrumentationScope, span ptrace.Span) []byte {
	return k.of(span.TraceID(), resource, scope, span.Attributes(), func(name string) (string, bool) {
		switch name {
		case pseudoSpanName:
			return span.Name(), true
		case pseudoSpanKind:
			return span.Kind().String(), true
		}
		return "", false
	})
}

func (k keys) log(resource pcommon.Resource, scope pcommon.InstrumentationScope, record plog.LogRecord) []byte {
	return k.of(record.TraceID(), resource, scope, record.Attributes(), func(name string) (string, bool) {
		switch name {
		case pseudoLogSeverity:
			return record.SeverityText(), true
		case pseudoLogBody:
			return record.Body().AsString(), true
		}
		return "", false
	})
}

// of builds one record's key. By trace ID: its 16 bytes, or a random key
// when it has none, as upstream does for logs. By attributes: each name
// in order, from the resource, else the scope, else a pseudo attribute,
// else the record, written name=value| or name=| when missing, as upstream.
func (k keys) of(traceID pcommon.TraceID, resource pcommon.Resource, scope pcommon.InstrumentationScope,
	record pcommon.Map, pseudo func(string) (string, bool),
) []byte {
	if k.byTraceID {
		if traceID.IsEmpty() {
			return randomKey()
		}
		return traceID[:]
	}
	var key strings.Builder
	for _, name := range k.attributes {
		key.WriteString(name + "=" + valueOf(name, resource, scope, record, pseudo) + "|")
	}
	return []byte(key.String())
}

func valueOf(name string, resource pcommon.Resource, scope pcommon.InstrumentationScope,
	record pcommon.Map, pseudo func(string) (string, bool),
) string {
	if value, ok := resource.Attributes().Get(name); ok {
		return value.AsString()
	}
	if value, ok := scope.Attributes().Get(name); ok {
		return value.AsString()
	}
	if value, ok := pseudo(name); ok {
		return value
	}
	if value, ok := record.Get(name); ok {
		return value.AsString()
	}
	return ""
}

// randomKey spreads records without a trace ID over the receivers.
func randomKey() []byte {
	key := make([]byte, 16)
	_, _ = rand.Read(key) // never fails: crypto/rand panics instead
	return key
}

// splitTraces puts each span into the part for its owner in owners,
// keeping its resource and scope.
func splitTraces(traces ptrace.Traces, k keys, owners ring.Ring) map[string]ptrace.Traces {
	parts := map[string]ptrace.Traces{}
	for _, resource := range traces.ResourceSpans().All() {
		for _, scope := range resource.ScopeSpans().All() {
			copies := map[string]ptrace.ScopeSpans{}
			for _, span := range scope.Spans().All() {
				owner := owners.Owner(k.span(resource.Resource(), scope.Scope(), span))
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
				owner := owners.Owner(k.log(resource.Resource(), scope.Scope(), record))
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
