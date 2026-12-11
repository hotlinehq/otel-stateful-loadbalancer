package statefulloadbalancingexporter_test

import (
	"math"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The gauge of docs/decisions/exporter.md, decision 33: how old the oldest
// queued record of each shard is, by the record's own timestamp.
var _ = Describe("The exporter's oldest record age", func() {
	var sut *exporterSUT

	Context("for traces over http, with two static receivers", func() {
		BeforeEach(func() { sut = forExporter("traces", "route") })

		It("is zero for every shard once its queue is empty, named by the owner's host and port", func() {
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Eventually(sut.Ages).WithArguments("traces").Should(HaveLen(64))
			Eventually(sut.Ages).WithArguments("traces").Should(HaveEach(HaveField("Seconds", BeZero())))
			Expect(sut.AgeOf("traces", "a")).To(HaveField("Server", sut.OwnerServer("a")))
		})

		It("is the age of the oldest record queued for an owner that refuses, not the newest's, and stays across a restart", func() {
			sut.Refuse(sut.OwnerOf("a"))
			sut.SendAged("traces", "a", time.Minute, time.Hour)
			Eventually(sut.AgeOf).WithArguments("traces", "a").Should(BeReportedAs(BeAnHourOld()))
			sut.RestartWith(0, 1)
			Eventually(sut.AgeOf).WithArguments("traces", "a").Should(BeReportedAs(BeAnHourOld()))
		})

		It("leaves a record with no time out of the age, and still sends it", func() {
			sut.Refuse(sut.OwnerOf("a"))
			sut.SendAged("traces", "a", noTime, time.Hour)
			Eventually(sut.AgeOf).WithArguments("traces", "a").Should(BeReportedAs(BeAnHourOld()))
			sut.Accept(sut.OwnerOf("a"))
			Eventually(sut.Delivered).Should(ConsistOf("a-0", "a-1"))
		})

		It("is zero while the oldest queued part has no record with a time", func() {
			sut.Refuse(sut.OwnerOf("a"))
			sut.SendAged("traces", "a", noTime)
			Consistently(sut.AgeOf, "300ms").WithArguments("traces", "a").Should(BeReportedAs(BeZero()))
		})

		It("counts a record from the future as zero", func() {
			sut.Refuse(sut.OwnerOf("a"))
			sut.SendAged("traces", "a", -time.Hour)
			Consistently(sut.AgeOf, "300ms").WithArguments("traces", "a").Should(BeReportedAs(BeZero()))
		})

		It("reports nothing for a signal that never queued data", func() {
			sut.Send(letters()...)
			Eventually(sut.Ages).WithArguments("traces").Should(HaveLen(64))
			Expect(sut.Ages("logs")).To(BeEmpty())
		})
	})

	Context("shared by every signal", func() {
		BeforeEach(func() { sut = forSharedExporter("route") })

		It("takes each signal's own time: a span's start, a data point's time, a log record's time, a profile's time", func() {
			sut.Refuse(sut.OwnerOf("a"))
			for _, signal := range []string{"traces", "metrics", "logs", "profiles"} {
				sut.SendAged(signal, "a", time.Hour)
				Eventually(sut.AgeOf).WithArguments(signal, "a").Should(BeReportedAs(BeAnHourOld()), signal)
			}
		})

		It("takes a log record's observed time when it has no time of its own", func() {
			sut.Refuse(sut.OwnerOf("a"))
			sut.SendLogObserved("a", time.Hour)
			Eventually(sut.AgeOf).WithArguments("logs", "a").Should(BeReportedAs(BeAnHourOld()))
		})
	})

	It("reports nothing before the first ring, as no shard has an owner", func() {
		sut = forExporterOnBrokenDisk()
		sut.SendAs("traces", letters()...)
		Consistently(sut.Ages, "300ms").WithArguments("traces").Should(BeEmpty())
	})

	It("is named over grpc by the owner's host and port too", func() {
		sut = forExporterOver("grpc", "traces", "route")
		sut.Send(letters()...)
		Eventually(sut.Ages).WithArguments("traces").Should(HaveLen(64))
		Expect(sut.AgeOf("traces", "a")).To(HaveField("Server", sut.OwnerServer("a")))
	})
})

// noTime is a record with no timestamp, for SendAged.
const noTime time.Duration = math.MinInt64

// BeAnHourOld matches an age in seconds of an hour, give or take the test's
// own run time.
func BeAnHourOld() OmegaMatcher {
	return And(BeNumerically(">=", time.Hour.Seconds()), BeNumerically("<", (time.Hour+time.Minute).Seconds()))
}

// BeReportedAs matches an age the gauge reports, in seconds.
func BeReportedAs(seconds OmegaMatcher) OmegaMatcher {
	return And(HaveField("Reported", BeTrue()), HaveField("Seconds", seconds))
}

// age is one point of the gauge, Reported when there is one.
type age struct {
	Reported bool
	Seconds  float64
	// Server is the owner's server.address and server.port, if any.
	Server owner
}

type owner struct {
	Address string
	Port    int64
}

// Servers are the owners the gauge names, one per shard of signal.
func (a *ageReader) servers(signal string) []owner {
	var servers []owner
	for _, age := range a.ages(signal) {
		servers = append(servers, age.Server)
	}
	return servers
}

// ageReader reads the age gauge as the Collector's own telemetry exports
// it, with the test telemetry mdatagen made for the exporter.
type ageReader struct{ telemetry *componenttest.Telemetry }

func newAgeReader() *ageReader {
	return &ageReader{telemetry: componenttest.NewTelemetry()}
}

// ages are the gauge's points for signal, by shard.
func (a *ageReader) ages(signal string) map[int]age {
	ages := map[int]age{}
	gauge, err := a.telemetry.GetMetric("otelcol.statefulloadbalancer.oldest_record.age")
	if err != nil {
		// Not reported yet.
		return ages
	}
	Expect(gauge.Unit).WithOffset(2).To(Equal("s"))
	for _, point := range gauge.Data.(metricdata.Gauge[float64]).DataPoints {
		if value, _ := point.Attributes.Value("otelcol.signal"); value.AsString() != signal {
			continue
		}
		shard, _ := point.Attributes.Value("statefulloadbalancer.shard")
		address, _ := point.Attributes.Value("server.address")
		port, _ := point.Attributes.Value("server.port")
		ages[int(shard.AsInt64())] = age{Reported: true, Seconds: point.Value, Server: owner{Address: address.AsString(), Port: port.AsInt64()}}
	}
	return ages
}

// Ages are the gauge's points for signal, by shard.
func (s *exporterSUT) Ages(signal string) map[int]age {
	s.lock.Lock()
	reader := s.ageReader
	s.lock.Unlock()
	return reader.ages(signal)
}

// AgeOf is the gauge's point for the shard of a route value.
func (s *exporterSUT) AgeOf(signal, value string) age {
	s.lock.Lock()
	shard := ring.Shard([]byte(s.routingKey[0]+"="+value+"|"), s.shardsOf[s.last])
	s.lock.Unlock()
	return s.Ages(signal)[shard]
}

// OwnerServer is the host and port of the owner of a route value's shard.
func (s *exporterSUT) OwnerServer(value string) owner {
	host, port := s.hostAndPortOf(s.OwnerOf(value))
	return owner{Address: host, Port: int64(port)}
}

// SendAged sends, in one batch, a record of signal routed by value for
// each age: its time is that long ago, or none for noTime. Labels are
// value-0, value-1 and so on.
func (s *exporterSUT) SendAged(signal, value string, ages ...time.Duration) {
	name := s.routingKey[0]
	now := time.Now()
	at := func(i int) pcommon.Timestamp {
		if ages[i] == noTime {
			return 0
		}
		return pcommon.NewTimestampFromTime(now.Add(-ages[i]))
	}
	labels := make([]string, len(ages))
	for i := range ages {
		labels[i] = value + "-" + string(rune('0'+i))
		s.expect(labels[i], name+"="+value+"|")
	}
	switch signal {
	case "traces":
		traces := ptrace.NewTraces()
		spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
		for i, label := range labels {
			span := spans.AppendEmpty()
			span.Attributes().PutStr(name, value)
			span.Attributes().PutStr("label", label)
			span.SetStartTimestamp(at(i))
			span.SetEndTimestamp(pcommon.NewTimestampFromTime(now))
		}
		s.sendTraces(traces)
	case "metrics":
		metrics := pmetric.NewMetrics()
		points := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints()
		for i, label := range labels {
			point := points.AppendEmpty()
			point.Attributes().PutStr(name, value)
			point.Attributes().PutStr("label", label)
			point.SetTimestamp(at(i))
			// A series that started long before: its start is not the
			// point's time.
			point.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(-10 * time.Hour)))
		}
		s.sendMetrics(metrics)
	case "logs":
		logs := plog.NewLogs()
		records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
		for i, label := range labels {
			record := records.AppendEmpty()
			record.Attributes().PutStr(name, value)
			record.Attributes().PutStr("label", label)
			record.SetTimestamp(at(i))
			// Seen now: the record's own time comes first.
			record.SetObservedTimestamp(pcommon.NewTimestampFromTime(now))
		}
		s.sendLogs(logs)
	default:
		profiles := newProfiles()
		scope := profiles.ResourceProfiles().AppendEmpty().ScopeProfiles().AppendEmpty()
		for i, label := range labels {
			addProfile(profiles, scope, map[string]string{name: value, "label": label}, 1)
			scope.Profiles().At(i).SetTime(at(i))
		}
		s.sendProfiles(profiles)
	}
}

// SendLogObserved sends a log record routed by value with no time of its
// own, seen ago.
func (s *exporterSUT) SendLogObserved(value string, ago time.Duration) {
	s.expect(value, s.routingKey[0]+"="+value+"|")
	logs := plog.NewLogs()
	record := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	record.Attributes().PutStr(s.routingKey[0], value)
	record.Attributes().PutStr("label", value)
	record.SetObservedTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(-ago)))
	s.sendLogs(logs)
}
