package statefulloadbalancingexporter_test

import (
	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configcompression"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/exporter"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter's settings (docs/decisions/exporter.md, decisions 1 and 2):
// a small set, named like upstream's where they mean the same.
var _ = Describe("The exporter's settings", func() {
	var sut configSUT
	BeforeEach(func() { sut = forConfig() })

	It("is named stateful_loadbalancing in Collector config", func() {
		Expect(sut.TypeInConfig()).To(Equal("stateful_loadbalancing"))
	})

	It("has a default config that passes the Collector's checks", func() {
		Expect(componenttest.CheckConfigStruct(sut.Default())).To(Succeed())
	})

	It("routes by trace ID, names the header ring-version, waits 5 seconds and compresses with gzip by default", func() {
		Expect(sut.Default().RoutingKey).To(Equal("traceID"))
		Expect(sut.Default().VersionHeader).To(Equal("ring-version"))
		Expect(sut.Default().Timeout.Seconds()).To(Equal(5.0))
		Expect(sut.Default().Compression).To(Equal(configcompression.TypeGzip))
	})

	It("accepts a config with a store and a queue on disk", func() {
		Expect(sut.Valid().Validate()).To(Succeed())
	})

	It("needs a store", func() {
		config := sut.Valid()
		config.Store = component.ID{}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoStore))
	})

	It("needs a queue on disk, so a restart loses nothing", func() {
		config := sut.Valid()
		config.Queue.Storage = configstorage.ID{}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoQueueStorage))
	})

	It("refuses an unknown routing key", func() {
		config := sut.Valid()
		config.RoutingKey = "metric"
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrRoutingKey))
	})

	It("needs routing attributes when routing by attributes, and refuses them otherwise, as upstream", func() {
		config := sut.Valid()
		config.RoutingKey = "attributes"
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrRoutingAttributes))
		config.RoutingAttributes = []string{"route"}
		Expect(config.Validate()).To(Succeed())
		config.RoutingKey = "service"
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrRoutingAttributes))
	})

	It("refuses a version header name that HTTP does not allow", func() {
		config := sut.Valid()
		config.VersionHeader = ""
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrVersionHeader))
		config.VersionHeader = "ring version"
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrVersionHeader))
		config.VersionHeader = "x-ring"
		Expect(config.Validate()).To(Succeed())
	})

	It("compresses with gzip or not at all", func() {
		config := sut.Valid()
		config.Compression = configcompression.Type("none")
		Expect(config.Validate()).To(Succeed())
		config.Compression = configcompression.TypeZstd
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrCompression))
	})

	It("needs a timeout above zero", func() {
		config := sut.Valid()
		config.Timeout = 0
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrTimeout))
	})
})

type configSUT struct {
	factory exporter.Factory
}

func forConfig() configSUT {
	return configSUT{factory: statefulloadbalancingexporter.NewFactory()}
}

func (s configSUT) TypeInConfig() string { return s.factory.Type().String() }

func (s configSUT) Default() *statefulloadbalancingexporter.Config {
	return s.factory.CreateDefaultConfig().(*statefulloadbalancingexporter.Config)
}

// Valid is the default config plus the two required settings.
func (s configSUT) Valid() *statefulloadbalancingexporter.Config {
	config := s.Default()
	config.Store = component.MustNewID("ring_store")
	config.Queue.Storage = configstorage.ID(component.MustNewID("file_storage"))
	return config
}
