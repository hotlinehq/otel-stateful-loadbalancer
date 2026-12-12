// Package batch builds the OTLP batches the load test sends, and reads them
// back where the fake receivers get them. Every record carries two
// attributes: load.seq, its number, counted from 0 across every batch one
// Maker builds, and load.key, its routing key. The sender routes by
// load.key (by trace_id for traces, which holds the key too), so the fakes
// can tell which records arrived, how often, and at which receiver.
package batch

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

// The attribute names every record carries.
const (
	SeqAttribute = "load.seq"
	KeyAttribute = "load.key"
)

// Signal is one kind of OpenTelemetry data: logs, traces or metrics.
type Signal string

// The signals the load test sends. Profiles are left out (Peter,
// 2026-12-12, Q3).
const (
	Logs    Signal = "logs"
	Traces  Signal = "traces"
	Metrics Signal = "metrics"
)

// ErrSignal refuses a signal other than logs, traces and metrics.
var ErrSignal = errors.New("signal: must be logs, traces or metrics")

// ErrRecord refuses a record without a whole-number load.seq and load.key.
var ErrRecord = errors.New("record: load.seq and load.key must be whole numbers")

// ErrBatchShape refuses a batch with no records or keys, or more keys a call
// than records.
var ErrBatchShape = errors.New("batch: size and keys must be at least 1, keys per call from 1 to size")

// ParseSignal reads a signal's name.
func ParseSignal(name string) (Signal, error) {
	switch s := Signal(name); s {
	case Logs, Traces, Metrics:
		return s, nil
	default:
		return "", fmt.Errorf("%w, not %q", ErrSignal, name)
	}
}

// Path is where OTLP over HTTP takes the signal.
func (s Signal) Path() string { return "/v1/" + string(s) }

// Maker builds batches of one signal. One Maker is shared by every virtual
// user of a k6 run, so record numbers never repeat within the run.
type Maker struct {
	signal Signal
	size   int
	keys   int
	// keysPerCall is how many different keys one batch holds.
	keysPerCall int
	next        atomic.Int64
}

// NewMaker builds batches of size records over keys routing keys, each
// batch holding keysPerCall of them in turn: as many as size spreads a
// batch over every shard, 1 gives each batch one key, as from one client.
func NewMaker(signal Signal, size, keys, keysPerCall int) (*Maker, error) {
	if _, err := ParseSignal(string(signal)); err != nil {
		return nil, err
	}
	if size < 1 || keys < 1 || keysPerCall < 1 || keysPerCall > size {
		return nil, fmt.Errorf("%w: size %d, keys %d, keys per call %d", ErrBatchShape, size, keys, keysPerCall)
	}
	return &Maker{signal: signal, size: size, keys: keys, keysPerCall: keysPerCall}, nil
}

// Make builds the next batch as an OTLP protobuf request body, every record
// stamped with now. It gives the number of the batch's first record; the
// others follow it.
func (m *Maker) Make(now time.Time) (body []byte, first int64) {
	first = m.next.Add(int64(m.size)) - int64(m.size)
	stamp := pcommon.NewTimestampFromTime(now)
	switch m.signal {
	case Traces:
		body = m.traces(first, stamp)
	case Metrics:
		body = m.metrics(first, stamp)
	default:
		body = m.logs(first, stamp)
	}
	return body, first
}

// Size is the number of records in each batch.
func (m *Maker) Size() int { return m.size }

// key is the key of record seq: batch b holds keys b*keysPerCall on, in
// turn.
func (m *Maker) key(seq int64) int64 {
	b, j := seq/int64(m.size), seq%int64(m.size)
	return (b*int64(m.keysPerCall) + j%int64(m.keysPerCall)) % int64(m.keys)
}

func (m *Maker) logs(first int64, stamp pcommon.Timestamp) []byte {
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for seq := first; seq < first+int64(m.size); seq++ {
		record := records.AppendEmpty()
		record.SetTimestamp(stamp)
		record.Body().SetStr("load test record")
		mark(record.Attributes(), seq, m.key(seq))
	}
	return mustMarshal(plogotlp.NewExportRequestFromLogs(logs).MarshalProto())
}

func (m *Maker) traces(first int64, stamp pcommon.Timestamp) []byte {
	traces := ptrace.NewTraces()
	spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	for seq := first; seq < first+int64(m.size); seq++ {
		span := spans.AppendEmpty()
		span.SetName("load test span")
		span.SetTraceID(TraceIDOf(m.key(seq)))
		span.SetSpanID(pcommon.SpanID(bigEndian(seq + 1)))
		span.SetStartTimestamp(stamp)
		span.SetEndTimestamp(stamp)
		mark(span.Attributes(), seq, m.key(seq))
	}
	return mustMarshal(ptraceotlp.NewExportRequestFromTraces(traces).MarshalProto())
}

func (m *Maker) metrics(first int64, stamp pcommon.Timestamp) []byte {
	metrics := pmetric.NewMetrics()
	metric := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	metric.SetName("load.value")
	points := metric.SetEmptyGauge().DataPoints()
	for seq := first; seq < first+int64(m.size); seq++ {
		point := points.AppendEmpty()
		point.SetTimestamp(stamp)
		point.SetIntValue(seq)
		mark(point.Attributes(), seq, m.key(seq))
	}
	return mustMarshal(pmetricotlp.NewExportRequestFromMetrics(metrics).MarshalProto())
}

// TraceIDOf is the trace every span of a key belongs to, so routing by
// trace_id routes by key.
func TraceIDOf(key int64) pcommon.TraceID {
	var id pcommon.TraceID
	first := bigEndian(key + 1)
	copy(id[:8], first[:])
	return id
}

// bigEndian writes n, most significant byte first. A span or trace ID of
// all zeros is not valid, so callers add 1 to a number from 0.
func bigEndian(n int64) [8]byte {
	var b [8]byte
	for i := 7; i >= 0; i-- {
		b[i] = byte(n & 0xff)
		n >>= 8
	}
	return b
}

func mark(attributes pcommon.Map, seq, key int64) {
	attributes.PutInt(SeqAttribute, seq)
	attributes.PutInt(KeyAttribute, key)
}

// mustMarshal ends the program if a batch built here cannot be encoded:
// that is a bug in this package, not a condition of the run.
func mustMarshal(body []byte, err error) []byte {
	if err != nil {
		panic(fmt.Sprintf("batch: encoding a batch built here: %v", err))
	}
	return body
}

// Read calls each with the number and key of every record in an OTLP
// protobuf request body of the signal.
func Read(signal Signal, body []byte, each func(seq, key int64)) error {
	switch signal {
	case Logs:
		request := plogotlp.NewExportRequest()
		if err := request.UnmarshalProto(body); err != nil {
			return err
		}
		return readLogs(request.Logs(), each)
	case Traces:
		request := ptraceotlp.NewExportRequest()
		if err := request.UnmarshalProto(body); err != nil {
			return err
		}
		return readTraces(request.Traces(), each)
	case Metrics:
		request := pmetricotlp.NewExportRequest()
		if err := request.UnmarshalProto(body); err != nil {
			return err
		}
		return readMetrics(request.Metrics(), each)
	default:
		return fmt.Errorf("%w, not %q", ErrSignal, signal)
	}
}

func readLogs(logs plog.Logs, each func(seq, key int64)) error {
	for _, resource := range logs.ResourceLogs().All() {
		for _, scope := range resource.ScopeLogs().All() {
			for _, record := range scope.LogRecords().All() {
				if err := readMark(record.Attributes(), each); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func readTraces(traces ptrace.Traces, each func(seq, key int64)) error {
	for _, resource := range traces.ResourceSpans().All() {
		for _, scope := range resource.ScopeSpans().All() {
			for _, span := range scope.Spans().All() {
				if err := readMark(span.Attributes(), each); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func readMetrics(metrics pmetric.Metrics, each func(seq, key int64)) error {
	for _, resource := range metrics.ResourceMetrics().All() {
		for _, scope := range resource.ScopeMetrics().All() {
			for _, metric := range scope.Metrics().All() {
				for _, point := range metric.Gauge().DataPoints().All() {
					if err := readMark(point.Attributes(), each); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func readMark(attributes pcommon.Map, each func(seq, key int64)) error {
	seq, okSeq := attributes.Get(SeqAttribute)
	key, okKey := attributes.Get(KeyAttribute)
	if !okSeq || !okKey || seq.Type() != pcommon.ValueTypeInt || key.Type() != pcommon.ValueTypeInt {
		return ErrRecord
	}
	each(seq.Int(), key.Int())
	return nil
}
