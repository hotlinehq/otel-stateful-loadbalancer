package statefulloadbalancingexporter_test

import (
	"context"
	"net/http"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configauth"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configoptional"
	"google.golang.org/grpc/credentials"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Receivers that ask who calls, with an auth extension in front of their
// guard (receiver auth requirements, Q1 to Q5, Peter, 2026-12-14). The
// exporter takes the Collector's own client settings, so every call it
// makes carries the same credentials: data, probe calls and fence calls.
var _ = Describe("The exporter, with receivers that ask who calls", func() {
	for _, protocol := range []string{"http", "grpc"} {
		Context("over "+protocol, func() {
			It("signs data, probe calls and fence calls with the authenticator it names, so the ring opens and the data arrives", func() {
				sut := forExporterBehindAuth(protocol, signedBy("authorization", "Bearer secret"))
				sut.Send(letters()...)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
				Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
				Expect(sut.SignedCallKinds()).To(Equal([]string{"", "fence", "probe"}))
				Expect(sut.UnsignedCallKinds()).To(BeEmpty())
			})

			It("puts its fixed headers on data, probe calls and fence calls", func() {
				sut := forExporterBehindAuth(protocol, withFixedHeader("x-tenant", "blue"))
				sut.Send(letters()...)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
				Expect(sut.SignedCallKinds()).To(Equal([]string{"", "fence", "probe"}))
				Expect(sut.UnsignedCallKinds()).To(BeEmpty())
			})

			It("never opens a receiver it cannot sign in to: the receiver refuses its probe calls, so it sends no opening call", func() {
				sut := forExporterBehindAuth(protocol, unsigned("authorization", "Bearer secret"))
				sut.Send(letters()...)
				Eventually(sut.UnsignedCallKinds).Should(ContainElement("probe"))
				Expect(sut.UnsignedCallKinds()).NotTo(ContainElement("fence"))
				Expect(sut.SignedCallKinds()).To(BeEmpty())
				Expect(sut.Admits(0, 1)).To(BeFalse())
				Expect(sut.Admits(1, 1)).To(BeFalse())
				Expect(sut.Delivered()).To(BeEmpty())
			})

			It("refuses to start when its authenticator is not one of the Collector's extensions", func() {
				Expect(startWith(func(c *statefulloadbalancingexporter.Config) {
					overProtocol(c, protocol)
					c.Receivers.Static = []string{map[string]string{"http": "http://a:4318", "grpc": "a:4317"}[protocol]}
					tlsOf(c).Insecure = true
					authOf(c).AuthenticatorID = component.MustNewID("missingauth")
				})).To(MatchError(ContainSubstring("missingauth")))
			})
		})
	}
})

// authSetup is how the receivers ask and what the exporter sends.
type authSetup struct {
	asked askedHeader
	// tune changes the exporter's config, given the asked header.
	tune func(*statefulloadbalancingexporter.Config)
	// signs says the exporter sends the asked header, so the ring opens.
	signs bool
}

// signedBy is receivers that ask for header set to value, and an
// exporter whose authenticator, an extension, adds it to every call.
func signedBy(header, value string) authSetup {
	return authSetup{asked: askedHeader{name: header, value: value}, signs: true, tune: func(c *statefulloadbalancingexporter.Config) {
		authOf(c).AuthenticatorID = tokenAuthID()
	}}
}

// withFixedHeader is receivers that ask for header set to value, and an
// exporter with it as a fixed header.
func withFixedHeader(header, value string) authSetup {
	return authSetup{asked: askedHeader{name: header, value: value}, signs: true, tune: func(c *statefulloadbalancingexporter.Config) {
		fixed := configopaque.MapList{{Name: header, Value: configopaque.String(value)}}
		if c.GRPC.HasValue() {
			c.GRPC.Get().Headers = fixed
		} else {
			c.HTTP.Get().Headers = fixed
		}
	}}
}

// unsigned is receivers that ask for header set to value, and an
// exporter that sends neither.
func unsigned(header, value string) authSetup {
	return authSetup{asked: askedHeader{name: header, value: value}, tune: func(*statefulloadbalancingexporter.Config) {}}
}

// forExporterBehindAuth runs a traces exporter over protocol, routing by
// route, with receivers 0 and 1 that ask for setup's header. The Collector
// holds a token authenticator that adds it.
func forExporterBehindAuth(protocol string, setup authSetup) *exporterSUT {
	s := newExporterSUT(newMemoryStorage(), 0, protocol, []string{"traces"}, setup.tune, []string{"route"})
	s.asked = setup.asked
	s.extensions = map[component.ID]component.Component{tokenAuthID(): tokenAuth{header: setup.asked.name, value: setup.asked.value}}
	// A ring the receivers refuse cannot commit.
	s.changeWaits = !setup.signs
	s.run()
	return s
}

// authOf is the auth settings of the config's client block, turned on.
func authOf(c *statefulloadbalancingexporter.Config) *configauth.Config {
	if c.GRPC.HasValue() {
		c.GRPC.Get().Auth = configoptional.Some(configauth.Config{})
		return c.GRPC.Get().Auth.Get()
	}
	c.HTTP.Get().Auth = configoptional.Some(configauth.Config{})
	return c.HTTP.Get().Auth.Get()
}

// tokenAuthID names the token authenticator among the Collector's
// extensions.
func tokenAuthID() component.ID { return component.MustNewID("tokenauth") }

// tokenAuth is an auth extension as bearertokenauth is one: it adds a
// header with a fixed value to every HTTP request and every gRPC call.
type tokenAuth struct{ header, value string }

func (tokenAuth) Start(context.Context, component.Host) error { return nil }
func (tokenAuth) Shutdown(context.Context) error              { return nil }

func (t tokenAuth) RoundTripper(base http.RoundTripper) (http.RoundTripper, error) {
	return roundTripper(func(request *http.Request) (*http.Response, error) {
		request = request.Clone(request.Context())
		request.Header.Set(t.header, t.value)
		return base.RoundTrip(request)
	}), nil
}

func (t tokenAuth) PerRPCCredentials() (credentials.PerRPCCredentials, error) { return t, nil }

func (t tokenAuth) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{t.header: t.value}, nil
}

// RequireTransportSecurity is false, as the test receivers talk plain
// gRPC; bearertokenauth itself asks for TLS.
func (tokenAuth) RequireTransportSecurity() bool { return false }

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }
