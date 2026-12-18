package ringguardextension_test

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/hotlinehq/otel-stateful-loadbalancer/extension/ringguardextension"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configgrpc"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configmiddleware"
	"go.opentelemetry.io/collector/config/confignet"
	"go.opentelemetry.io/collector/extension/extensiontest"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The same guard in front of a Collector gRPC server, as the OTLP
// receiver's gRPC protocol lists it under middlewares
// (docs/decisions/exporter.md, decision 10): the version and the start
// token travel as gRPC metadata, a refusal is Unavailable, and a fence call
// is an export with nothing in it.
var _ = Describe("The ring guard extension on a gRPC server", func() {
	var sut *grpcGuardSUT
	BeforeEach(func() { sut = forGRPCServerWithGuard() })

	It("refuses a versioned export with Unavailable until the proposer opens the receiver", func() {
		Expect(sut.Send(8)).To(Equal(codes.Unavailable))
		Expect(sut.ServiceGot()).To(BeZero())
	})

	It("names the start token while closed, and opens only with it", func() {
		token := sut.FenceWithoutToken(8)
		Expect(token).NotTo(BeEmpty())
		Expect(sut.FenceWithToken(8, "not-the-token")).To(Equal(codes.Unavailable))
		Expect(sut.Send(8)).To(Equal(codes.Unavailable))
		Expect(sut.FenceWithToken(8, token)).To(Equal(codes.OK))
		Expect(sut.Send(8)).To(Equal(codes.OK))
		Expect(sut.ServiceGot()).To(Equal(1))
	})

	It("passes exports at or above the version it was opened at, and refuses older ones", func() {
		sut.OpenAt(8)
		Expect(sut.Send(9)).To(Equal(codes.OK))
		Expect(sut.Send(8)).To(Equal(codes.Unavailable))
		Expect(sut.ServiceGot()).To(Equal(1))
	})

	It("names its floor in the reply metadata of a fence answer (store decision 24)", func() {
		sut.OpenAt(8)
		Expect(sut.FloorOnFence(9)).To(Equal("9"))
		Expect(sut.FloorOnFence(7)).To(Equal("9"))
	})

	It("names its floor on every answer: an export let through, one without the version, and a bad version (store decision 24)", func() {
		sut.OpenAt(8)
		Expect(sut.FloorOnSend("9")).To(Equal("9"))
		Expect(sut.FloorOnSend()).To(Equal("9"))
		Expect(sut.FloorOnSend("nine")).To(Equal("9"))
		Expect(sut.FloorOnSend("8", "9")).To(Equal("9"))
	})

	It("names no floor before it has seen a version, as a header carries no 0", func() {
		Expect(sut.FloorOnRefusal(8)).To(BeEmpty())
	})

	It("names its floor when it refuses an export", func() {
		sut.OpenAt(8)
		Expect(sut.FloorOnRefusal(7)).To(Equal("8"))
	})

	It("names the start token when it refuses an export while closed", func() {
		Expect(sut.TokenOnRefusal(8)).To(Equal(sut.FenceWithoutToken(8)))
	})

	It("answers a fence call only after the exports it already let through have finished, so an old owner never saves after the switch", func() {
		sut.OpenAt(8)
		sut.HoldService()
		sut.SendInBackground(8)
		Eventually(sut.ServiceGot).Should(Equal(1))
		answer := sut.FenceInBackground(9)
		Consistently(answer, "100ms").ShouldNot(Receive())
		sut.ReleaseService()
		Eventually(answer).Should(Receive(Equal(codes.OK)))
	})

	It("is one guard with the HTTP server: a fence call over HTTP waits for an export over gRPC", func() {
		sut.OpenAt(8)
		sut.HoldService()
		sut.SendInBackground(8)
		Eventually(sut.ServiceGot).Should(Equal(1))
		answer := sut.HTTPFenceInBackground(9)
		Consistently(answer, "100ms").ShouldNot(Receive())
		sut.ReleaseService()
		Eventually(answer).Should(Receive(Equal(http.StatusOK)))
		Expect(sut.Send(8)).To(Equal(codes.Unavailable))
	})

	It("never passes a fence call on to the service", func() {
		sut.OpenAt(8)
		Expect(sut.FenceWithoutToken(9)).To(BeEmpty())
		Expect(sut.ServiceGot()).To(BeZero())
		Expect(sut.Send(8)).To(Equal(codes.Unavailable))
	})

	It("names the start token while closed on a probe call, an empty export without the version, and passes it to the service", func() {
		Expect(sut.Probe()).NotTo(BeEmpty())
		Expect(sut.ServiceGot()).To(Equal(1))
		sut.OpenAt(8)
		Expect(sut.Probe()).To(BeEmpty())
		Expect(sut.Send(8)).To(Equal(codes.OK))
	})

	It("passes an export without the version, as a sender that does not route by ring (spec rule 6)", func() {
		Expect(sut.SendWithMetadata()).To(Equal(codes.OK))
		Expect(sut.ServiceGot()).To(Equal(1))
	})

	It("refuses two versions or one that is not a version with InvalidArgument", func() {
		Expect(sut.SendWithMetadata(receiver.DefaultVersionHeader, "8", receiver.DefaultVersionHeader, "9")).To(Equal(codes.InvalidArgument))
		Expect(sut.SendWithMetadata(receiver.DefaultVersionHeader, "eight")).To(Equal(codes.InvalidArgument))
		Expect(sut.ServiceGot()).To(BeZero())
	})

	// A sender that keeps parts names the start token it last read on each
	// export (exporter decision 38), the same rules as over HTTP.
	Context("for a sender that names the start token", func() {
		BeforeEach(func() { sut.OpenAt(8) })

		It("passes an export that names its own start token, and names the token back", func() {
			token := sut.ProbeNamingToken("0")
			Expect(token).NotTo(BeEmpty())
			code, named := sut.SendNamingToken(8, token)
			Expect(code).To(Equal(codes.OK))
			Expect(named).To(Equal(token))
		})

		It("refuses an export that names another start token with Unavailable, naming its own, so the sender replays first", func() {
			token := sut.ProbeNamingToken("0")
			code, named := sut.SendNamingToken(8, "a-token-from-before-a-restart")
			Expect(code).To(Equal(codes.Unavailable))
			Expect(named).To(Equal(token))
			Expect(sut.ServiceGot()).To(Equal(1))
		})

		It("names no start token on a probe call that names none, so the proposer still reads a named token as closed", func() {
			Expect(sut.Probe()).To(BeEmpty())
		})
	})

	It("names no start token in its answer to the opening call, which carried one, as the proposer reads a named token as closed", func() {
		token := sut.FenceWithoutToken(8)
		Expect(token).NotTo(BeEmpty())
		Expect(sut.FenceWithMetadata(sut.versionHeader, "8", sut.tokenHeader, token)).To(BeEmpty())
	})

	It("reads header names given in capitals, as gRPC metadata names are always small letters", func() {
		sut = forGRPCServerWithGuardNamed("X-Ring", "X-Start")
		sut.OpenAt(8)
		Expect(sut.Send(8)).To(Equal(codes.OK))
		Expect(sut.Send(7)).To(Equal(codes.Unavailable))
	})
})

type grpcGuardSUT struct {
	client        ptraceotlp.GRPCClient
	httpAddress   string
	versionHeader string
	tokenHeader   string
	served        atomic.Int64
	lock          sync.Mutex
	held          chan struct{}
}

func forGRPCServerWithGuard() *grpcGuardSUT {
	return forGRPCServerWithGuardNamed(receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)
}

// forGRPCServerWithGuardNamed starts a Collector gRPC server whose config
// lists the extension under middlewares, with an OTLP traces service
// behind it, and a client for it. A Collector HTTP server shares the same
// guard, as an OTLP receiver with both protocols does.
func forGRPCServerWithGuardNamed(versionHeader, tokenHeader string) *grpcGuardSUT {
	s := &grpcGuardSUT{versionHeader: versionHeader, tokenHeader: tokenHeader}
	factory := ringguardextension.NewFactory()
	config := &ringguardextension.Config{VersionHeader: versionHeader, StartTokenHeader: tokenHeader}
	guard, err := factory.Create(context.Background(), extensiontest.NewNopSettings(factory.Type()), config)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(guard.Start(context.Background(), componenttest.NewNopHost())).WithOffset(1).To(Succeed())
	DeferCleanup(guard.Shutdown, context.Background())
	id := component.NewID(factory.Type())
	extensions := map[component.ID]component.Component{id: guard}
	server := configgrpc.ServerConfig{
		NetAddr:     confignet.AddrConfig{Endpoint: "127.0.0.1:0", Transport: confignet.TransportTypeTCP},
		Middlewares: []configmiddleware.Config{{ID: id}},
	}
	listener, err := server.NetAddr.Listen(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	grpcServer, err := server.ToServer(context.Background(), extensions, componenttest.NewNopTelemetrySettings())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	ptraceotlp.RegisterGRPCServer(grpcServer, &countingTraces{s: s})
	go func() { _ = grpcServer.Serve(listener) }()
	DeferCleanup(grpcServer.Stop)
	s.startHTTPServer(extensions, id)
	connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	DeferCleanup(connection.Close)
	s.client = ptraceotlp.NewGRPCClient(connection)
	return s
}

// Send exports one span routed with ring v.
func (s *grpcGuardSUT) Send(v int) codes.Code {
	return s.SendWithMetadata(s.versionHeader, strconv.Itoa(v))
}

// SendWithMetadata exports one span with these metadata names and values.
func (s *grpcGuardSUT) SendWithMetadata(pairs ...string) codes.Code {
	code, _ := s.export(oneSpan(), pairs)
	return code
}

// FenceWithoutToken sends a fence call at v and gives the start token the
// answer names, if any.
func (s *grpcGuardSUT) FenceWithoutToken(v int) string {
	return s.FenceWithMetadata(s.versionHeader, strconv.Itoa(v))
}

// FenceWithMetadata sends a fence call with these metadata names and
// values, and gives the start token the answer names.
func (s *grpcGuardSUT) FenceWithMetadata(pairs ...string) string {
	_, answer := s.export(ptraceotlp.NewExportRequest(), pairs)
	return firstValue(answer, s.tokenHeader)
}

func firstValue(md metadata.MD, name string) string {
	values := md.Get(name)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

// Probe sends a probe call, marked as the proposer marks it, and gives the
// start token the answer names, if any.
func (s *grpcGuardSUT) Probe() string {
	_, answer := s.export(ptraceotlp.NewExportRequest(), []string{"x-ring-call", "probe"})
	return firstValue(answer, s.tokenHeader)
}

// ProbeNamingToken sends a sender's probe call, naming the start token it
// knows or 0, and gives the start token the answer names.
func (s *grpcGuardSUT) ProbeNamingToken(token string) string {
	_, answer := s.export(ptraceotlp.NewExportRequest(), []string{"x-ring-call", "probe", s.tokenHeader, token})
	return firstValue(answer, s.tokenHeader)
}

// SendNamingToken exports one span at v naming token, and gives the code
// and the start token the answer names.
func (s *grpcGuardSUT) SendNamingToken(v int, token string) (codes.Code, string) {
	code, answer := s.export(oneSpan(), []string{s.versionHeader, strconv.Itoa(v), s.tokenHeader, token})
	return code, firstValue(answer, s.tokenHeader)
}

// FenceWithToken sends a fence call at v carrying token.
func (s *grpcGuardSUT) FenceWithToken(v int, token string) codes.Code {
	code, _ := s.export(ptraceotlp.NewExportRequest(), []string{s.versionHeader, strconv.Itoa(v), s.tokenHeader, token})
	return code
}

// OpenAt opens the receiver as the proposer does.
func (s *grpcGuardSUT) OpenAt(v int) {
	token := s.FenceWithoutToken(v)
	Expect(token).WithOffset(1).NotTo(BeEmpty())
	Expect(s.FenceWithToken(v, token)).WithOffset(1).To(Equal(codes.OK))
}

// startHTTPServer starts a Collector HTTP server with the same guard.
func (s *grpcGuardSUT) startHTTPServer(extensions map[component.ID]component.Component, id component.ID) {
	config := confighttp.NewDefaultServerConfig()
	config.NetAddr.Endpoint = "127.0.0.1:0"
	config.NetAddr.Transport = confignet.TransportTypeTCP
	config.Middlewares = []configmiddleware.Config{{ID: id}}
	listener, err := config.ToListener(context.Background())
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	s.httpAddress = listener.Addr().String()
	server, err := config.ToServer(context.Background(), extensions, componenttest.NewNopTelemetrySettings(),
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	go func() { _ = server.Serve(listener) }()
	DeferCleanup(server.Close)
}

// TokenOnRefusal exports one span at v, which the guard must refuse, and
// gives the start token the refusal names.
func (s *grpcGuardSUT) TokenOnRefusal(v int) string {
	code, answer := s.export(oneSpan(), []string{s.versionHeader, strconv.Itoa(v)})
	Expect(code).WithOffset(1).To(Equal(codes.Unavailable))
	return firstValue(answer, s.tokenHeader)
}

// FloorOnFence sends a fence call at v and gives the floor the answer
// names.
func (s *grpcGuardSUT) FloorOnFence(v int) string {
	_, answer := s.export(ptraceotlp.NewExportRequest(), []string{s.versionHeader, strconv.Itoa(v)})
	return firstValue(answer, s.versionHeader)
}

// FloorOnSend exports one span with these version header values, none
// for an export without the header, and gives the floor the answer names.
func (s *grpcGuardSUT) FloorOnSend(versions ...string) string {
	var pairs []string
	for _, version := range versions {
		pairs = append(pairs, s.versionHeader, version)
	}
	_, answer := s.export(oneSpan(), pairs)
	return firstValue(answer, s.versionHeader)
}

// FloorOnRefusal exports one span at v, which the guard must refuse, and
// gives the floor the refusal names.
func (s *grpcGuardSUT) FloorOnRefusal(v int) string {
	code, answer := s.export(oneSpan(), []string{s.versionHeader, strconv.Itoa(v)})
	Expect(code).WithOffset(1).To(Equal(codes.Unavailable))
	return firstValue(answer, s.versionHeader)
}

// HoldService keeps every export the service gets busy until
// ReleaseService, as a slow save to disk would.
func (s *grpcGuardSUT) HoldService() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.held = make(chan struct{})
	DeferCleanup(s.ReleaseService)
}

func (s *grpcGuardSUT) ReleaseService() {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.held != nil {
		close(s.held)
		s.held = nil
	}
}

func (s *grpcGuardSUT) SendInBackground(v int) {
	go s.Send(v)
}

// FenceInBackground sends a fence call at v over gRPC and gives its answer
// when it comes.
func (s *grpcGuardSUT) FenceInBackground(v int) <-chan codes.Code {
	answer := make(chan codes.Code, 1)
	go func() {
		code, _ := s.export(ptraceotlp.NewExportRequest(), []string{s.versionHeader, strconv.Itoa(v)})
		answer <- code
	}()
	return answer
}

// HTTPFenceInBackground sends a fence call at v over HTTP and gives its
// status when it comes.
func (s *grpcGuardSUT) HTTPFenceInBackground(v int) <-chan int {
	answer := make(chan int, 1)
	go func() {
		defer GinkgoRecover()
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+s.httpAddress+"/v1/traces", http.NoBody)
		Expect(err).NotTo(HaveOccurred())
		request.Header.Set(s.versionHeader, strconv.Itoa(v))
		response, err := http.DefaultClient.Do(request)
		Expect(err).NotTo(HaveOccurred())
		Expect(response.Body.Close()).To(Succeed())
		answer <- response.StatusCode
	}()
	return answer
}

// waitIfHeld is the service's side of HoldService.
func (s *grpcGuardSUT) waitIfHeld() {
	s.lock.Lock()
	held := s.held
	s.lock.Unlock()
	if held != nil {
		<-held
	}
}

func (s *grpcGuardSUT) ServiceGot() int { return int(s.served.Load()) }

func (s *grpcGuardSUT) export(request ptraceotlp.ExportRequest, pairs []string) (codes.Code, metadata.MD) {
	ctx := metadata.AppendToOutgoingContext(context.Background(), pairs...)
	var header metadata.MD
	_, err := s.client.Export(ctx, request, grpc.Header(&header))
	return status.Code(err), header
}

func oneSpan() ptraceotlp.ExportRequest {
	request := ptraceotlp.NewExportRequest()
	request.Traces().ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("work")
	return request
}

// countingTraces is the service behind the guard: it counts what reaches
// it, and waits while the test holds it.
type countingTraces struct {
	ptraceotlp.UnimplementedGRPCServer
	s *grpcGuardSUT
}

func (c *countingTraces) Export(context.Context, ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	c.s.served.Add(1)
	c.s.waitIfHeld()
	return ptraceotlp.NewExportResponse(), nil
}
