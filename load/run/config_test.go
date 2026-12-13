package run_test

import (
	"encoding/base64"
	"encoding/json"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The Collector's config for a line", func() {
	var sut configSUT
	BeforeEach(func() { sut = forConfig() })

	It("routes every signal through the exporter, with the queue on disk", func() {
		config := sut.For(sut.Steady())
		Expect(config.Path("service", "pipelines", "logs", "exporters")).To(ConsistOf("stateful_loadbalancing"))
		Expect(config.Path("service", "pipelines", "traces", "exporters")).To(ConsistOf("stateful_loadbalancing"))
		Expect(config.Path("service", "pipelines", "metrics", "exporters")).To(ConsistOf("stateful_loadbalancing"))
		Expect(config.Path("exporters", "stateful_loadbalancing", "queue", "storage")).To(Equal("file_storage"))
		Expect(config.Path("extensions", "file_storage", "directory")).To(Equal("/work/queue"))
	})

	It("lists the receivers, keeps the ring on disk, and routes by load.key, traces by trace_id", func() {
		config := sut.For(sut.Steady())
		exporter := []string{"exporters", "stateful_loadbalancing"}
		Expect(config.Path(append(exporter, "receivers", "static")...)).To(ConsistOf("http://a", "http://b"))
		Expect(config.Path(append(exporter, "store")...)).To(HaveKey("in_memory"))
		Expect(config.Path(append(exporter, "routing_key", "default")...)).To(ConsistOf(batch.KeyAttribute))
		Expect(config.Path(append(exporter, "routing_key", "traces")...)).To(ConsistOf("trace_id"))
	})

	It("keeps the default shard queue size unless the line sets one", func() {
		Expect(sut.For(sut.Steady()).Path("exporters", "stateful_loadbalancing", "queue")).NotTo(HaveKey("shard_size_mib"))
		Expect(sut.For(sut.FullQueue()).Path("exporters", "stateful_loadbalancing", "queue", "shard_size_mib")).To(BeEquivalentTo(1))
	})

	It("reads the receivers from a file for the ring change line, so one can be added", func() {
		config := sut.For(sut.RingChange())
		Expect(config.Path("exporters", "stateful_loadbalancing", "receivers", "file", "path")).To(Equal("/work/receivers.yaml"))
		Expect(config.Path("exporters", "stateful_loadbalancing", "receivers")).NotTo(HaveKey("static"))
	})

	It("pushes the Collector's own numbers to the runner every second, over OTLP", func() {
		reader := sut.For(sut.Steady()).Readers()[0]
		Expect(reader).To(HaveKeyWithValue("interval", BeEquivalentTo(1000)))
		Expect(sut.EndpointOf(reader)).To(Equal("http://127.0.0.1:9/v1/metrics"))
	})

	It("names the service, commit and line, so Grafana never mixes them with another's", func() {
		attributes := sut.For(sut.Steady()).ResourceAttributes()
		Expect(attributes).To(HaveKeyWithValue("service.name", "stateful-loadbalancer-load"))
		Expect(attributes).To(HaveKeyWithValue("service.version", "abc123"))
		Expect(attributes).To(HaveKeyWithValue("service.instance.id", "steady-logs-100"))
		Expect(attributes).To(HaveKeyWithValue("load.line", "steady-logs-100"))
		Expect(attributes).To(HaveKeyWithValue("load.signal", "logs"))
		Expect(attributes).To(HaveKeyWithValue("load.rate", "100"))
	})

	It("serves no profile pages in a measured repeat, so profiling never slows its numbers", func() {
		config := sut.For(sut.Steady())
		Expect(config.Path("extensions")).NotTo(HaveKey("pprof"))
		Expect(config.Path("service", "extensions")).To(ConsistOf("file_storage"))
	})

	It("serves Go's profile pages on this computer only in the extra run that takes profiles", func() {
		sut.WithProfilePages()
		config := sut.For(sut.Steady())
		Expect(config.Path("extensions", "pprof", "endpoint")).To(Equal("127.0.0.1:7"))
		Expect(config.Path("service", "extensions")).To(ConsistOf("file_storage", "pprof"))
	})

	It("sends nothing to Grafana when its address is not set", func() {
		Expect(sut.For(sut.Steady()).Readers()).To(HaveLen(1))
	})

	It("also pushes to Grafana every 10 seconds when its address is set, signed in", func() {
		sut.WithGrafana()
		readers := sut.For(sut.Steady()).Readers()
		Expect(readers).To(HaveLen(2))
		Expect(readers[1]).To(HaveKeyWithValue("interval", BeEquivalentTo(10000)))
		Expect(sut.EndpointOf(readers[1])).To(Equal("https://otlp.example/otlp/v1/metrics"))
		Expect(sut.AuthorizationOf(readers[1])).To(Equal("Basic " + base64.StdEncoding.EncodeToString([]byte("123:secret"))))
	})
})

type configSUT struct{ setup run.Setup }

func forConfig() configSUT {
	return configSUT{setup: run.Setup{
		Receivers:    []string{"http://a", "http://b"},
		Work:         "/work",
		IngestPort:   8,
		TelemetryURL: "http://127.0.0.1:9/v1/metrics",
		Commit:       "abc123",
	}}
}

func (s *configSUT) WithGrafana() {
	s.setup.Grafana = run.Grafana{Endpoint: "https://otlp.example/otlp", Username: "123", Password: "secret"}
}

func (s *configSUT) WithProfilePages() { s.setup.ProfilePort = 7 }

func (s configSUT) Steady() run.Line     { return pick("steady-logs-100") }
func (s configSUT) FullQueue() run.Line  { return pick("full-queue") }
func (s configSUT) RingChange() run.Line { return pick("ring-change") }

func pick(name string) run.Line {
	lines, err := run.Pick(run.Lines(), []string{name})
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return lines[0]
}

type parsedConfig map[string]any

func (s configSUT) For(line run.Line) parsedConfig {
	var config parsedConfig
	Expect(json.Unmarshal(run.CollectorConfig(line, s.setup), &config)).WithOffset(1).To(Succeed())
	return config
}

func (c parsedConfig) Path(keys ...string) any {
	var at any = map[string]any(c)
	for _, key := range keys {
		m, ok := at.(map[string]any)
		Expect(ok).WithOffset(1).To(BeTrue(), "no map at %q", key)
		at = m[key]
	}
	return at
}

func (c parsedConfig) Readers() []map[string]any {
	var readers []map[string]any
	for _, reader := range c.Path("service", "telemetry", "metrics", "readers").([]any) {
		readers = append(readers, reader.(map[string]any)["periodic"].(map[string]any))
	}
	return readers
}

func (c parsedConfig) ResourceAttributes() map[string]string {
	attributes := map[string]string{}
	for _, pair := range c.Path("service", "telemetry", "resource", "attributes").([]any) {
		p := pair.(map[string]any)
		attributes[p["name"].(string)] = p["value"].(string)
	}
	return attributes
}

func (s configSUT) EndpointOf(reader map[string]any) string {
	return otlpOf(reader)["endpoint"].(string)
}

func (s configSUT) AuthorizationOf(reader map[string]any) string {
	header := otlpOf(reader)["headers"].([]any)[0].(map[string]any)
	Expect(header["name"]).To(Equal("Authorization"))
	return header["value"].(string)
}

func otlpOf(reader map[string]any) map[string]any {
	return reader["exporter"].(map[string]any)["otlp"].(map[string]any)
}
