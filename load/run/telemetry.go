package run

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
)

// The Collector's own numbers the runner reads.
const (
	cpuMetric       = "otelcol_process_cpu_seconds"
	allocatedMetric = "otelcol_process_runtime_total_alloc_bytes"
	residentMetric  = "otelcol_process_memory_rss"
	ageMetric       = "otelcol.statefulloadbalancer.oldest_record.age"
)

var (
	// ErrNoTelemetry says the Collector sent no numbers in time.
	ErrNoTelemetry = errors.New("the Collector sent no telemetry in time")
	// ErrAgeAttributes refuses an oldest record age point without its
	// shard, owner and signal: the exporter renamed one, and every shard
	// would otherwise count as owned by nobody.
	ErrAgeAttributes = errors.New(ageMetric + ": a point lacks statefulloadbalancer.shard, server.address, server.port or otelcol.signal")
)

// ShardAge is the oldest record age of one shard's queue, and which
// receiver owns the shard.
type ShardAge struct {
	Shard   int64
	Owner   string // host:port
	Signal  string
	Seconds float64
}

// Snapshot is one push of the Collector's own numbers.
type Snapshot struct {
	CPUSeconds     float64
	AllocatedBytes float64
	ResidentBytes  float64
	Ages           []ShardAge
}

// Sink takes the Collector's own numbers over OTLP, as its telemetry
// sends them every second, and keeps the latest.
type Sink struct {
	server *http.Server
	url    string

	lock   sync.Mutex
	pushed *sync.Cond
	latest Snapshot
	pushes int
}

// StartSink listens on a free local port.
func StartSink() (*Sink, error) {
	var config net.ListenConfig
	listener, err := config.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &Sink{url: "http://" + listener.Addr().String() + "/v1/metrics"}
	s.pushed = sync.NewCond(&s.lock)
	s.server = &http.Server{Handler: http.HandlerFunc(s.take), ReadHeaderTimeout: 5 * time.Second}
	// uncaught: a test tool; a panic here should stop the run loudly.
	go func() { _ = s.server.Serve(listener) }()
	return s, nil
}

// URL is the address for the Collector's telemetry reader.
func (s *Sink) URL() string { return s.url }

// Close stops listening.
func (s *Sink) Close() { _ = s.server.Close() }

// Latest is the newest push.
func (s *Sink) Latest() Snapshot {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.latest
}

// Pushes counts the pushes so far.
func (s *Sink) Pushes() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.pushes
}

// WaitNewerThan waits, for at most limit, for a push after the first seen
// ones, and gives it.
func (s *Sink) WaitNewerThan(seen int, limit time.Duration) (Snapshot, error) {
	// The timer wakes the wait at the deadline itself, under the lock, so
	// a wait that starts after it fired sees the deadline passed.
	deadline := time.Now().Add(limit)
	timer := time.AfterFunc(time.Until(deadline), func() {
		s.lock.Lock()
		defer s.lock.Unlock()
		s.pushed.Broadcast()
	})
	defer timer.Stop()
	s.lock.Lock()
	defer s.lock.Unlock()
	for s.pushes <= seen {
		if !time.Now().Before(deadline) {
			return Snapshot{}, ErrNoTelemetry
		}
		s.pushed.Wait()
	}
	return s.latest, nil
}

func (s *Sink) take(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	request := pmetricotlp.NewExportRequest()
	if err := request.UnmarshalProto(body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	snapshot, err := read(request.Metrics())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.lock.Lock()
	s.latest = snapshot
	s.pushes++
	s.pushed.Broadcast()
	s.lock.Unlock()
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
}

func read(metrics pmetric.Metrics) (Snapshot, error) {
	var snapshot Snapshot
	for _, resource := range metrics.ResourceMetrics().All() {
		for _, scope := range resource.ScopeMetrics().All() {
			for _, metric := range scope.Metrics().All() {
				switch metric.Name() {
				case cpuMetric:
					snapshot.CPUSeconds = firstValue(metric.Sum().DataPoints())
				case allocatedMetric:
					snapshot.AllocatedBytes = firstValue(metric.Sum().DataPoints())
				case residentMetric:
					snapshot.ResidentBytes = firstValue(metric.Gauge().DataPoints())
				case ageMetric:
					ages, err := ages(metric.Gauge().DataPoints())
					if err != nil {
						return Snapshot{}, err
					}
					snapshot.Ages = ages
				}
			}
		}
	}
	return snapshot, nil
}

func firstValue(points pmetric.NumberDataPointSlice) float64 {
	if points.Len() == 0 {
		return 0
	}
	return value(points.At(0))
}

func value(point pmetric.NumberDataPoint) float64 {
	if point.ValueType() == pmetric.NumberDataPointValueTypeInt {
		return float64(point.IntValue())
	}
	return point.DoubleValue()
}

// ages reads the oldest record age of every shard, with its owner. The
// attribute names are the exporter's (its metadata.yaml); a point without
// one of them is refused.
func ages(points pmetric.NumberDataPointSlice) ([]ShardAge, error) {
	out := make([]ShardAge, 0, points.Len())
	for _, point := range points.All() {
		attributes := point.Attributes()
		shard, okShard := attribute(attributes, "statefulloadbalancer.shard", pcommon.ValueTypeInt)
		host, okHost := attribute(attributes, "server.address", pcommon.ValueTypeStr)
		port, okPort := attribute(attributes, "server.port", pcommon.ValueTypeInt)
		signal, okSignal := attribute(attributes, "otelcol.signal", pcommon.ValueTypeStr)
		if !okShard || !okHost || !okPort || !okSignal {
			return nil, ErrAgeAttributes
		}
		out = append(out, ShardAge{
			Shard:   shard.Int(),
			Owner:   net.JoinHostPort(host.Str(), strconv.FormatInt(port.Int(), 10)),
			Signal:  signal.Str(),
			Seconds: value(point),
		})
	}
	return out, nil
}

func attribute(attributes pcommon.Map, name string, kind pcommon.ValueType) (pcommon.Value, bool) {
	v, ok := attributes.Get(name)
	return v, ok && v.Type() == kind
}
