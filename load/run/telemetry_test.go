package run_test

import (
	"bytes"
	"context"
	"net/http"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The runner's copy of the Collector's own numbers", func() {
	var sut sinkSUT
	BeforeEach(func() {
		sut = forSink()
		DeferCleanup(sut.Close)
	})

	It("keeps processor time, memory handed out and memory held from the latest push", func() {
		sut.Push(numbers{cpu: 1.5, allocated: 1000, resident: 50 << 20})
		sut.Push(numbers{cpu: 2.5, allocated: 3000, resident: 60 << 20})
		latest := sut.Latest()
		Expect(latest.CPUSeconds).To(Equal(2.5))
		Expect(latest.AllocatedBytes).To(Equal(3000.0))
		Expect(latest.ResidentBytes).To(Equal(float64(60 << 20)))
	})

	It("keeps the oldest record age of every shard, with its owner", func() {
		sut.Push(numbers{ages: []run.ShardAge{
			{Shard: 3, Owner: "127.0.0.1:4001", Signal: "logs", Seconds: 12},
			{Shard: 9, Owner: "127.0.0.1:4002", Signal: "logs", Seconds: 0},
		}})
		Expect(sut.Latest().Ages).To(ConsistOf(
			run.ShardAge{Shard: 3, Owner: "127.0.0.1:4001", Signal: "logs", Seconds: 12},
			run.ShardAge{Shard: 9, Owner: "127.0.0.1:4002", Signal: "logs", Seconds: 0},
		))
	})

	It("waits for a push newer than one already seen", func() {
		sut.Push(numbers{cpu: 1})
		seen := sut.Pushes()
		go sut.Push(numbers{cpu: 2})
		Expect(sut.WaitNewerThan(seen).CPUSeconds).To(Equal(2.0))
	})

	It("gives up waiting for a push that never comes", func() {
		_, err := sut.sink.WaitNewerThan(sut.Pushes(), 50*time.Millisecond)
		Expect(err).To(MatchError(run.ErrNoTelemetry))
	})

	It("refuses an age point without its shard or owner, so a renamed attribute never reads as no owner", func() {
		Expect(sut.PushAgeWithout("server.address")).To(Equal(http.StatusBadRequest))
		Expect(sut.PushAgeWithout("statefulloadbalancer.shard")).To(Equal(http.StatusBadRequest))
		Expect(sut.Pushes()).To(BeZero())
	})

	It("never waits past its limit, however short", func() {
		for range 200 {
			_, err := sut.sink.WaitNewerThan(sut.Pushes(), time.Millisecond)
			Expect(err).To(MatchError(run.ErrNoTelemetry))
		}
	})

	It("refuses a body that is not OTLP", func() {
		Expect(sut.PostRaw([]byte("not protobuf"))).To(Equal(http.StatusBadRequest))
		Expect(sut.Pushes()).To(BeZero())
	})
})

type sinkSUT struct{ sink *run.Sink }

func forSink() sinkSUT {
	sink, err := run.StartSink()
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return sinkSUT{sink: sink}
}

func (s sinkSUT) Close() { s.sink.Close() }

type numbers struct {
	cpu, allocated, resident float64
	ages                     []run.ShardAge
}

func (s sinkSUT) Push(n numbers) {
	metrics := pmetric.NewMetrics()
	list := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics()
	cpu := list.AppendEmpty()
	cpu.SetName("otelcol_process_cpu_seconds")
	cpu.SetEmptySum().DataPoints().AppendEmpty().SetDoubleValue(n.cpu)
	allocated := list.AppendEmpty()
	allocated.SetName("otelcol_process_runtime_total_alloc_bytes")
	allocated.SetEmptySum().DataPoints().AppendEmpty().SetIntValue(int64(n.allocated))
	resident := list.AppendEmpty()
	resident.SetName("otelcol_process_memory_rss")
	resident.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(int64(n.resident))
	age := list.AppendEmpty()
	age.SetName("otelcol.statefulloadbalancer.oldest_record.age")
	points := age.SetEmptyGauge().DataPoints()
	for _, a := range n.ages {
		point := points.AppendEmpty()
		point.SetDoubleValue(a.Seconds)
		point.Attributes().PutInt("statefulloadbalancer.shard", a.Shard)
		point.Attributes().PutStr("otelcol.signal", a.Signal)
		point.Attributes().PutStr("server.address", "127.0.0.1")
		point.Attributes().PutInt("server.port", portOf(a.Owner))
	}
	body, err := pmetricotlp.NewExportRequestFromMetrics(metrics).MarshalProto()
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(s.PostRaw(body)).WithOffset(1).To(Equal(http.StatusOK))
}

func (s sinkSUT) PushAgeWithout(name string) int {
	metrics := pmetric.NewMetrics()
	age := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	age.SetName("otelcol.statefulloadbalancer.oldest_record.age")
	point := age.SetEmptyGauge().DataPoints().AppendEmpty()
	point.Attributes().PutInt("statefulloadbalancer.shard", 1)
	point.Attributes().PutStr("otelcol.signal", "logs")
	point.Attributes().PutStr("server.address", "127.0.0.1")
	point.Attributes().PutInt("server.port", 4001)
	point.Attributes().Remove(name)
	body, err := pmetricotlp.NewExportRequestFromMetrics(metrics).MarshalProto()
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return s.PostRaw(body)
}

func portOf(owner string) int64 {
	var port int64
	for _, c := range owner[len("127.0.0.1:"):] {
		port = port*10 + int64(c-'0')
	}
	return port
}

func (s sinkSUT) PostRaw(body []byte) int {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, s.sink.URL(), bytes.NewReader(body))
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	answer, err := http.DefaultClient.Do(request)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	Expect(answer.Body.Close()).WithOffset(2).To(Succeed())
	return answer.StatusCode
}

func (s sinkSUT) Latest() run.Snapshot { return s.sink.Latest() }
func (s sinkSUT) Pushes() int          { return s.sink.Pushes() }

func (s sinkSUT) WaitNewerThan(seen int) run.Snapshot {
	snapshot, err := s.sink.WaitNewerThan(seen, 5*time.Second)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return snapshot
}
