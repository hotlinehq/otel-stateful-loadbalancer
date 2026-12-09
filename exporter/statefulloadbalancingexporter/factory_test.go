package statefulloadbalancingexporter_test

import (
	"context"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exportertest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Until step 3 of docs/work-plan.md the exporter only exists, so that the
// Collector builder and the image have a real component to build. A
// Collector configured to use it must refuse to start, never drop data.
var _ = Describe("The exporter before it is built", func() {
	var sut factorySUT
	BeforeEach(func() { sut = forFactory() })

	It("is named stateful_loadbalancing in Collector config", func() {
		Expect(sut.TypeInConfig()).To(Equal("stateful_loadbalancing"))
	})

	It("has a default config that passes the Collector's checks", func() {
		Expect(sut.CheckDefaultConfig()).To(Succeed())
	})

	It("refuses to start for traces", func() {
		Expect(sut.StartForTraces()).To(MatchError(statefulloadbalancingexporter.ErrNotBuiltYet))
	})

	It("refuses to start for logs", func() {
		Expect(sut.StartForLogs()).To(MatchError(statefulloadbalancingexporter.ErrNotBuiltYet))
	})
})

type factorySUT struct {
	factory exporter.Factory
}

func forFactory() factorySUT {
	return factorySUT{factory: statefulloadbalancingexporter.NewFactory()}
}

func (s factorySUT) TypeInConfig() string {
	return s.factory.Type().String()
}

func (s factorySUT) CheckDefaultConfig() error {
	return componenttest.CheckConfigStruct(s.factory.CreateDefaultConfig())
}

func (s factorySUT) StartForTraces() error {
	_, err := s.factory.CreateTraces(context.Background(), s.settings(), s.factory.CreateDefaultConfig())
	return err
}

func (s factorySUT) StartForLogs() error {
	_, err := s.factory.CreateLogs(context.Background(), s.settings(), s.factory.CreateDefaultConfig())
	return err
}

func (s factorySUT) settings() exporter.Settings {
	return exportertest.NewNopSettings(component.MustNewType("stateful_loadbalancing"))
}
