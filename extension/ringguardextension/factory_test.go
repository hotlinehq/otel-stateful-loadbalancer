package ringguardextension_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/hotlinehq/otel-stateful-loadbalancer/extension/ringguardextension"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configmiddleware"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/extension/extensiontest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The receiver guard as a Collector extension: a Collector's HTTP server
// (as the OTLP receiver has) lists it under middlewares, and the guard
// stands in front of every request (docs/work-plan.md, step 2).
var _ = Describe("The ring guard extension", func() {
	var sut *extensionSUT

	It("is named ring_guard in Collector config", func() {
		Expect(forFactory().TypeInConfig()).To(Equal("ring_guard"))
	})

	It("has a default config that passes the Collector's checks, with the default header names", func() {
		sut = forFactory()
		Expect(sut.CheckDefaultConfig()).To(Succeed())
		Expect(sut.DefaultHeaders()).To(Equal([]string{receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader}))
	})

	It("refuses header names the guard cannot use", func() {
		sut = forFactory()
		Expect(sut.ValidateHeaders("x-ring-version", "x-ring-version")).To(MatchError(receiver.ErrHeaderNames))
		Expect(sut.StartWithHeaders("ring-version", "x-ring-start")).To(MatchError(receiver.ErrHeaderNames))
	})

	Context("listed as a middleware of a Collector HTTP server", func() {
		BeforeEach(func() {
			sut = forServerWithGuard()
			DeferCleanup(sut.Close)
		})

		It("refuses a versioned request until the proposer opens the receiver", func() {
			Expect(sut.Send(8)).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.ServiceGot()).To(BeZero())
		})

		It("opens with a compressed fence call, as a Collector's OTLP client sends by default", func() {
			Expect(sut.OpenAtCompressed(8)).To(Equal(http.StatusOK))
			Expect(sut.Send(8)).To(Equal(http.StatusOK))
			Expect(sut.ServiceGot()).To(Equal(1))
		})

		It("passes requests at or above the version it was opened at, and refuses older ones", func() {
			Expect(sut.OpenAt(8)).To(Equal(http.StatusOK))
			Expect(sut.Send(8)).To(Equal(http.StatusOK))
			Expect(sut.Send(7)).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.ServiceGot()).To(Equal(1))
		})

		It("names the floor a fence call found in the version header (store decision 24)", func() {
			sut.OpenAt(8)
			Expect(sut.FloorOnFenceCall(9)).To(Equal("8"))
		})
	})
})

type extensionSUT struct {
	factory extension.Factory
	server  *http.Server
	address string
	served  atomic.Int64
}

func forFactory() *extensionSUT {
	return &extensionSUT{factory: ringguardextension.NewFactory()}
}

// forServerWithGuard starts a Collector HTTP server whose config lists the
// extension under middlewares, as the OTLP receiver's would.
func forServerWithGuard() *extensionSUT {
	s := forFactory()
	guard, err := s.factory.Create(context.Background(), extensiontest.NewNopSettings(s.factory.Type()), s.factory.CreateDefaultConfig())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(guard.Start(context.Background(), componenttest.NewNopHost())).WithOffset(1).To(Succeed())
	DeferCleanup(guard.Shutdown, context.Background())
	id := component.NewID(s.factory.Type())
	config := confighttp.NewDefaultServerConfig()
	config.NetAddr.Endpoint = "127.0.0.1:0"
	config.NetAddr.Transport = "tcp"
	config.Middlewares = []configmiddleware.Config{{ID: id}}
	listener, err := config.ToListener(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.address = listener.Addr().String()
	service := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.served.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	s.server, err = config.ToServer(context.Background(), map[component.ID]component.Component{id: guard},
		componenttest.NewNopTelemetrySettings(), service)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	go func() { _ = s.server.Serve(listener) }()
	return s
}

func (s *extensionSUT) TypeInConfig() string { return s.factory.Type().String() }

func (s *extensionSUT) CheckDefaultConfig() error {
	return componenttest.CheckConfigStruct(s.factory.CreateDefaultConfig())
}

func (s *extensionSUT) DefaultHeaders() []string {
	config := s.factory.CreateDefaultConfig().(*ringguardextension.Config)
	return []string{config.VersionHeader, config.StartTokenHeader}
}

func (s *extensionSUT) ValidateHeaders(version, token string) error {
	config := &ringguardextension.Config{VersionHeader: version, StartTokenHeader: token}
	return config.Validate()
}

func (s *extensionSUT) StartWithHeaders(version, token string) error {
	config := &ringguardextension.Config{VersionHeader: version, StartTokenHeader: token}
	_, err := s.factory.Create(context.Background(), extensiontest.NewNopSettings(s.factory.Type()), config)
	return err
}

// Send sends a data request routed with ring v.
func (s *extensionSUT) Send(v int) int {
	code, _ := s.post("telemetry", map[string]string{receiver.DefaultVersionHeader: itoa(v)})
	return code
}

// OpenAt opens the receiver as the proposer does: a fence call without a
// token to learn it, then one with it.
func (s *extensionSUT) OpenAt(v int) int {
	_, reply := s.post("", map[string]string{receiver.DefaultVersionHeader: itoa(v)})
	token := reply.Get(receiver.DefaultStartTokenHeader)
	Expect(token).WithOffset(1).NotTo(BeEmpty())
	code, _ := s.post("", map[string]string{receiver.DefaultVersionHeader: itoa(v), receiver.DefaultStartTokenHeader: token})
	return code
}

// OpenAtCompressed opens the receiver with fence calls compressed with
// gzip, which the Collector unpacks before the guard sees them.
func (s *extensionSUT) OpenAtCompressed(v int) int {
	compressed := map[string]string{receiver.DefaultVersionHeader: itoa(v), "Content-Encoding": "gzip"}
	_, reply := s.post(gzipped(""), compressed)
	token := reply.Get(receiver.DefaultStartTokenHeader)
	Expect(token).WithOffset(1).NotTo(BeEmpty())
	compressed[receiver.DefaultStartTokenHeader] = token
	code, _ := s.post(gzipped(""), compressed)
	return code
}

func (s *extensionSUT) ServiceGot() int { return int(s.served.Load()) }

func (s *extensionSUT) Close() {
	Expect(s.server.Close()).To(Succeed())
}

// FloorOnFenceCall sends a fence call at v and gives the floor its answer
// names.
func (s *extensionSUT) FloorOnFenceCall(v int) string {
	_, reply := s.post("", map[string]string{receiver.DefaultVersionHeader: itoa(v)})
	return reply.Get(receiver.DefaultVersionHeader)
}

func (s *extensionSUT) post(body string, headers map[string]string) (int, http.Header) {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+s.address+"/v1/traces", strings.NewReader(body))
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	reply, err := http.DefaultClient.Do(request)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	Expect(reply.Body.Close()).WithOffset(2).To(Succeed())
	return reply.StatusCode, reply.Header
}

func gzipped(body string) string {
	var packed bytes.Buffer
	writer := gzip.NewWriter(&packed)
	_, err := writer.Write([]byte(body))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(writer.Close()).WithOffset(1).To(Succeed())
	return packed.String()
}

func itoa(v int) string { return strconv.Itoa(v) }
