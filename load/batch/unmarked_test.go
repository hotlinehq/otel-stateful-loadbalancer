package batch_test

import (
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"

	. "github.com/onsi/gomega"
)

// unmarked is a body of one record with no load.seq or load.key, as
// another sender would send.
func unmarked(signal batch.Signal) []byte {
	var body []byte
	var err error
	switch signal {
	case batch.Traces:
		traces := ptrace.NewTraces()
		traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		body, err = ptraceotlp.NewExportRequestFromTraces(traces).MarshalProto()
	case batch.Metrics:
		metrics := pmetric.NewMetrics()
		metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints().AppendEmpty()
		body, err = pmetricotlp.NewExportRequestFromMetrics(metrics).MarshalProto()
	default:
		logs := plog.NewLogs()
		logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		body, err = plogotlp.NewExportRequestFromLogs(logs).MarshalProto()
	}
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return body
}
