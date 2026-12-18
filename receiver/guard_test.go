package receiver_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing/iotest"

	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The receiver guard of docs/spec.md, "Normal work", and decisions 8 and 9
// in docs/decisions/store.md: it refuses versions below its floor, answers
// fence calls, and starts closed until a fence call with its start token
// opens it. It never reads the store.
var _ = Describe("The receiver guard", func() {
	var sut *guardSUT

	Context("just started", func() {
		BeforeEach(func() { sut = forStartedGuard() })

		It("refuses every versioned request until it is opened, so it never takes an old key after a restart", func() {
			Expect(sut.Send(1)).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.ServiceGot()).To(BeZero())
		})

		It("names its start token in every reply while closed, so the proposer can open it", func() {
			sut.Send(8)
			Expect(sut.LastToken()).NotTo(BeEmpty())
			sut.FenceCall(8)
			Expect(sut.LastToken()).NotTo(BeEmpty())
		})

		It("names its start token on a probe call too, an empty request without the version header, and passes it to the service unchanged", func() {
			Expect(sut.Probe()).To(Equal(http.StatusOK))
			Expect(sut.LastToken()).To(Equal(sut.Token()))
			Expect(sut.ServiceGot()).To(Equal(1))
			Expect(sut.ServiceRead()).To(BeEmpty())
		})

		It("picks a new start token on every start", func() {
			Expect(sut.Token()).NotTo(Equal(forStartedGuard().Token()))
		})

		It("passes a request without the version header, as with a single receiver and no balancer", func() {
			Expect(sut.SendWithoutVersion()).To(Equal(http.StatusOK))
			Expect(sut.ServiceGot()).To(Equal(1))
		})

		It("opens at the version of a fence call that carries its start token", func() {
			Expect(sut.OpenAt(9)).To(Equal(http.StatusOK))
			Expect(sut.LastToken()).To(BeEmpty())
			Expect(sut.Send(9)).To(Equal(http.StatusOK))
			Expect(sut.Send(8)).To(Equal(http.StatusServiceUnavailable))
		})

		It("refuses a fence call with an old start token, so a late call from a frozen proposer cannot open it", func() {
			Expect(sut.FenceCallWithToken(9, "an-old-token")).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.Send(9)).To(Equal(http.StatusServiceUnavailable))
		})

		It("answers a fence call without a token and stays closed, so a ring change is not held up", func() {
			Expect(sut.FenceCall(9)).To(Equal(http.StatusOK))
			Expect(sut.Send(9)).To(Equal(http.StatusServiceUnavailable))
		})

		It("keeps the floor a fence call raised while closed, so opening at an older version cannot lower it", func() {
			sut.FenceCall(9)
			sut.OpenAt(8)
			Expect(sut.Send(8)).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.Send(9)).To(Equal(http.StatusOK))
		})
	})

	Context("opened at version 8", func() {
		BeforeEach(func() { sut = forGuardOpenAt(8) })

		It("passes a request at its floor to the service", func() {
			Expect(sut.Send(8)).To(Equal(http.StatusOK))
			Expect(sut.ServiceGot()).To(Equal(1))
		})

		It("refuses a request below its floor with 503, so the sender keeps it and routes it again", func() {
			Expect(sut.Send(7)).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.ServiceGot()).To(BeZero())
		})

		It("raises its floor on a request with a higher version", func() {
			sut.Send(9)
			Expect(sut.Send(8)).To(Equal(http.StatusServiceUnavailable))
		})

		It("raises its floor on a fence call, then answers 200", func() {
			Expect(sut.FenceCall(9)).To(Equal(http.StatusOK))
			Expect(sut.Send(8)).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.Send(9)).To(Equal(http.StatusOK))
		})

		It("never lowers its floor on a late fence call", func() {
			sut.FenceCall(9)
			Expect(sut.FenceCall(8)).To(Equal(http.StatusOK))
			Expect(sut.Send(8)).To(Equal(http.StatusServiceUnavailable))
		})

		It("answers fence calls itself, never passing them to the service", func() {
			sut.FenceCall(9)
			Expect(sut.ServiceGot()).To(BeZero())
		})

		It("refuses a version header that is not a positive whole number with 400", func() {
			Expect(sut.SendWithVersionHeader("08")).To(Equal(http.StatusBadRequest))
			Expect(sut.SendWithVersionHeader("")).To(Equal(http.StatusBadRequest))
			Expect(sut.SendWithVersionHeaders("9", "9")).To(Equal(http.StatusBadRequest))
			Expect(sut.ServiceGot()).To(BeZero())
		})

		It("answers a fence call only after the requests it already let through have finished, so an old owner never saves after the switch", func() {
			sut.HoldService()
			sut.SendInBackground(8)
			Eventually(sut.ServiceGot).Should(Equal(1))
			answer := sut.FenceCallInBackground(9)
			Consistently(answer, "100ms").ShouldNot(Receive())
			sut.ReleaseService()
			Eventually(answer).Should(Receive(Equal(http.StatusOK)))
		})

		It("treats an empty request of unknown length as a fence call, as a request the Collector has unpacked arrives", func() {
			Expect(sut.FenceCallOfUnknownLength(9)).To(Equal(http.StatusOK))
			Expect(sut.ServiceGot()).To(BeZero())
			Expect(sut.Send(8)).To(Equal(http.StatusServiceUnavailable))
		})

		It("refuses a request of unknown length whose body cannot be read with 400", func() {
			Expect(sut.SendWithBrokenBody(9)).To(Equal(http.StatusBadRequest))
			Expect(sut.ServiceGot()).To(BeZero())
		})

		It("trusts a request that says it is empty and never reads its body ahead", func() {
			Expect(sut.FenceCallWithUnreadableBody(9)).To(Equal(http.StatusOK))
			Expect(sut.ServiceGot()).To(BeZero())
		})

		It("passes a request of unknown length to the service with its whole body", func() {
			Expect(sut.SendOfUnknownLength(9)).To(Equal(http.StatusOK))
			Expect(sut.ServiceRead()).To(Equal("telemetry"))
		})

		It("never passes on an older version once a fence call is answered, with many requests at once", func() {
			Expect(sut.OlderPassedAfterFence(200)).To(BeZero())
		})
	})

	// A sender that keeps parts after the 200 names the start token it
	// last read on each data call, so a restarted receiver is never sent a
	// new part before that sender's replay (exporter decision 38).
	Context("opened, for a sender that names the start token", func() {
		BeforeEach(func() { sut = forGuardOpenAt(8) })

		It("passes a data request that names its own start token, and names the token back", func() {
			token := sut.OwnToken()
			Expect(sut.SendNamingToken(8, token)).To(Equal(http.StatusOK))
			Expect(sut.ServiceRead()).To(Equal("telemetry"))
			Expect(sut.LastToken()).To(Equal(token))
		})

		It("refuses a data request that names another start token with 503, naming its own, so the sender replays first", func() {
			Expect(sut.SendNamingToken(8, "a-token-from-before-a-restart")).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.ServiceGot()).To(BeZero())
			Expect(sut.LastToken()).To(Equal(sut.OwnToken()))
		})

		It("refuses a data request that asks with 0, which is no token", func() {
			Expect(sut.SendNamingToken(8, "0")).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.LastToken()).To(Equal(sut.OwnToken()))
		})

		It("names its start token on a probe call that names one, so a sender with nothing to send learns of a restart", func() {
			Expect(sut.ProbeNamingToken("0")).To(Equal(http.StatusOK))
			Expect(sut.LastToken()).To(Equal(sut.OwnToken()))
		})

		It("names no start token on a probe call that names none, so the proposer still reads a named token as closed", func() {
			Expect(sut.Probe()).To(Equal(http.StatusOK))
			Expect(sut.LastToken()).To(BeEmpty())
		})

		It("passes a data request that names no start token, as from a sender that keeps nothing", func() {
			Expect(sut.Send(8)).To(Equal(http.StatusOK))
			Expect(sut.LastToken()).To(BeEmpty())
		})

		It("lets a service that reads the headers itself, as the gRPC guard does, admit a request with or without a token", func() {
			Expect(sut.AdmittedDirectly(8, "")).To(BeTrue())
			Expect(sut.AdmittedDirectly(8, sut.OwnToken())).To(BeTrue())
			Expect(sut.AdmittedDirectly(8, "a-token-from-before-a-restart")).To(BeFalse())
			Expect(sut.AdmittedDirectly(7, "")).To(BeFalse())
		})

		It("still refuses a data request below its floor that names its own start token", func() {
			Expect(sut.SendNamingToken(7, sut.OwnToken())).To(Equal(http.StatusServiceUnavailable))
		})
	})

	Context("answering with its floor (decision 24)", func() {
		It("names its floor in the version header of a fence answer", func() {
			sut = forGuardOpenAt(8)
			Expect(sut.FenceCall(9)).To(Equal(http.StatusOK))
			Expect(sut.LastFloor()).To(Equal("9"))
			sut.FenceCall(7)
			Expect(sut.LastFloor()).To(Equal("9"))
		})

		It("names its floor when it refuses a request", func() {
			sut = forGuardOpenAt(8)
			sut.Send(9)
			Expect(sut.Send(7)).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.LastFloor()).To(Equal("9"))
		})

		It("names its floor when it refuses a fence call with an old start token", func() {
			sut = forStartedGuard()
			sut.FenceCall(8)
			Expect(sut.FenceCallWithToken(9, "an-old-token")).To(Equal(http.StatusServiceUnavailable))
			Expect(sut.LastFloor()).To(Equal("8"))
		})

		It("names its floor on a data request it lets through, so every answer says how far the receiver has gone", func() {
			sut = forGuardOpenAt(8)
			Expect(sut.Send(9)).To(Equal(http.StatusOK))
			Expect(sut.LastFloor()).To(Equal("9"))
		})

		It("answers a probe call with its floor alone once open, and never raises it", func() {
			sut = forGuardOpenAt(8)
			Expect(sut.Probe()).To(Equal(http.StatusOK))
			Expect(sut.LastFloor()).To(Equal("8"))
			Expect(sut.LastToken()).To(BeEmpty())
			Expect(sut.Send(8)).To(Equal(http.StatusOK))
		})

		It("names its floor on a request without the version header too", func() {
			sut = forGuardOpenAt(8)
			Expect(sut.SendWithoutVersion()).To(Equal(http.StatusOK))
			Expect(sut.LastFloor()).To(Equal("8"))
		})

		It("names its floor when it refuses a bad version header with 400", func() {
			sut = forGuardOpenAt(8)
			Expect(sut.SendWithVersionHeader("nine")).To(Equal(http.StatusBadRequest))
			Expect(sut.LastFloor()).To(Equal("8"))
		})

		It("names no floor before it has seen a version, as a header carries no 0", func() {
			sut = forStartedGuard()
			sut.Send(1)
			Expect(sut.LastFloor()).To(BeEmpty())
		})
	})

	Context("with its header names", func() {
		It("uses the names it is given", func() {
			sut = forStartedGuardWithHeaders("x-version", "x-start")
			Expect(sut.OpenAtWithHeaders(9, "x-version", "x-start")).To(Equal(http.StatusOK))
			Expect(sut.SendWithHeader("x-version", 8)).To(Equal(http.StatusServiceUnavailable))
		})

		It("refuses an empty header name, or the same name twice", func() {
			_, err := receiver.NewGuard("", "x-ring-start")
			Expect(err).To(MatchError(receiver.ErrHeaderNames))
			_, err = receiver.NewGuard("x-ring-version", "")
			Expect(err).To(MatchError(receiver.ErrHeaderNames))
			_, err = receiver.NewGuard("x-ring-version", "X-Ring-Version")
			Expect(err).To(MatchError(receiver.ErrHeaderNames))
		})

		It("refuses a header name that does not start with x- (Peter, 2026-12-10)", func() {
			_, err := receiver.NewGuard("ring-version", "x-ring-start")
			Expect(err).To(MatchError(receiver.ErrHeaderNames))
			_, err = receiver.NewGuard("x-ring-version", "ring-start")
			Expect(err).To(MatchError(receiver.ErrHeaderNames))
		})

		It("names its headers x-ring-version and x-ring-start by default", func() {
			Expect(receiver.DefaultVersionHeader).To(Equal("x-ring-version"))
			Expect(receiver.DefaultStartTokenHeader).To(Equal("x-ring-start"))
		})
	})

	Context("checking a header name", func() {
		It("accepts a name that starts with x-, in any case, and has only letters, digits, -, _ and .", func() {
			Expect(receiver.ValidHeaderName("x-ring-version")).To(BeTrue())
			Expect(receiver.ValidHeaderName("X-Ring_Version.2")).To(BeTrue())
			Expect(receiver.ValidHeaderName("x-az09")).To(BeTrue(), "the first and last letter and digit")
		})

		It("refuses a name without x-, x- alone, and a name with a space or other letters HTTP does not allow", func() {
			for _, name := range []string{"", "ring-version", "x-", "x-ring version", "x-ring:version", "x-ringé", "x-ring{", "x-ring/"} {
				Expect(receiver.ValidHeaderName(name)).To(BeFalse(), name)
			}
		})

		It("refuses a name HTTP allows but gRPC metadata does not, so the same name works over both (Peter, 2026-12-10)", func() {
			for _, name := range []string{"x-ring+version", "x-ring!", "x-ring~", "x-ring|v", "x-ring'v", "x-ring`"} {
				Expect(receiver.ValidHeaderName(name)).To(BeFalse(), name)
			}
		})

		It("refuses a name ending in -bin, whose values gRPC sends encoded where HTTP sends them as they are", func() {
			Expect(receiver.ValidHeaderName("x-ring-bin")).To(BeFalse())
			Expect(receiver.ValidHeaderName("X-Ring-BIN")).To(BeFalse())
		})
	})
})

type guardSUT struct {
	guard         *receiver.Guard
	handler       http.Handler
	versionHeader string
	tokenHeader   string
	served        atomic.Int64
	lastToken     string
	lastFloor     string
	// held, when set, keeps the service busy until it is closed.
	held     chan struct{}
	bodyLock sync.Mutex
	lastBody string
}

func forStartedGuard() *guardSUT {
	return forStartedGuardWithHeaders(receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)
}

func forStartedGuardWithHeaders(versionHeader, tokenHeader string) *guardSUT {
	guard, err := receiver.NewGuard(versionHeader, tokenHeader)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s := &guardSUT{guard: guard, versionHeader: versionHeader, tokenHeader: tokenHeader}
	s.handler = guard.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.served.Add(1)
		body, err := io.ReadAll(r.Body)
		Expect(err).NotTo(HaveOccurred())
		s.bodyLock.Lock()
		s.lastBody = string(body)
		held := s.held
		s.bodyLock.Unlock()
		if held != nil {
			<-held
		}
		w.WriteHeader(http.StatusOK)
	}))
	return s
}

func forGuardOpenAt(v ring.Version) *guardSUT {
	s := forStartedGuard()
	Expect(s.OpenAt(v)).WithOffset(1).To(Equal(http.StatusOK))
	return s
}

// Send sends a data request routed with ring v.
func (s *guardSUT) Send(v ring.Version) int {
	return s.SendWithHeader(s.versionHeader, v)
}

func (s *guardSUT) SendWithHeader(name string, v ring.Version) int {
	return s.do(data(), map[string][]string{name: {version(v)}})
}

func (s *guardSUT) SendWithVersionHeader(value string) int {
	return s.SendWithVersionHeaders(value)
}

func (s *guardSUT) SendWithVersionHeaders(values ...string) int {
	return s.do(data(), map[string][]string{s.versionHeader: values})
}

func (s *guardSUT) SendWithoutVersion() int {
	return s.do(data(), nil)
}

// Probe sends a probe call: an empty request without the version header,
// marked as the proposer marks it.
func (s *guardSUT) Probe() int {
	return s.do(fenceCall(), map[string][]string{"x-ring-call": {"probe"}})
}

// FenceCall sends a fence call at v without a start token, as the proposer
// does during a ring change.
func (s *guardSUT) FenceCall(v ring.Version) int {
	return s.do(fenceCall(), map[string][]string{s.versionHeader: {version(v)}})
}

func (s *guardSUT) FenceCallWithToken(v ring.Version, token string) int {
	return s.do(fenceCall(), map[string][]string{s.versionHeader: {version(v)}, s.tokenHeader: {token}})
}

// OpenAt opens the guard as the proposer does: it learns the start token
// from a reply, then sends a fence call carrying it.
func (s *guardSUT) OpenAt(v ring.Version) int {
	return s.OpenAtWithHeaders(v, s.versionHeader, s.tokenHeader)
}

func (s *guardSUT) OpenAtWithHeaders(v ring.Version, versionHeader, tokenHeader string) int {
	return s.do(fenceCall(), map[string][]string{versionHeader: {version(v)}, tokenHeader: {s.Token()}})
}

// SendNamingToken sends a data request routed with ring v that names the
// start token a sender last read.
func (s *guardSUT) SendNamingToken(v ring.Version, token string) int {
	return s.do(data(), map[string][]string{s.versionHeader: {version(v)}, s.tokenHeader: {token}})
}

// ProbeNamingToken sends a sender's probe call: an empty request without
// the version header, naming the start token the sender knows, or 0.
func (s *guardSUT) ProbeNamingToken(token string) int {
	return s.do(fenceCall(), map[string][]string{"x-ring-call": {"probe"}, s.tokenHeader: {token}})
}

// AdmittedDirectly asks the guard itself whether a data request at v,
// naming token or "" for none, may pass, as a service that reads the
// headers itself does, and lets it finish at once.
func (s *guardSUT) AdmittedDirectly(v ring.Version, token string) bool {
	admit := func() (func(), bool) { return s.guard.AdmitNamingToken(v, token) }
	if token == "" {
		admit = func() (func(), bool) { return s.guard.Admit(v) }
	}
	done, ok := admit()
	if ok {
		done()
	}
	return ok
}

// OwnToken asks the guard for its start token, open or closed, as a
// sender that keeps parts does: with a probe call naming 0.
func (s *guardSUT) OwnToken() string {
	code, reply := s.serve(fenceCall(), 0, map[string][]string{"x-ring-call": {"probe"}, s.tokenHeader: {"0"}})
	Expect(code).WithOffset(1).To(Equal(http.StatusOK))
	Expect(reply.Get(s.tokenHeader)).WithOffset(1).NotTo(BeEmpty())
	return reply.Get(s.tokenHeader)
}

// Token asks the closed guard for its start token, as the proposer does.
func (s *guardSUT) Token() string {
	s.Send(1)
	Expect(s.lastToken).WithOffset(1).NotTo(BeEmpty())
	return s.lastToken
}

func (s *guardSUT) LastToken() string { return s.lastToken }

// LastFloor is the version header of the last reply: the guard's floor.
func (s *guardSUT) LastFloor() string { return s.lastFloor }

// HoldService keeps every request the service gets busy until
// ReleaseService, as a slow save to disk would.
func (s *guardSUT) HoldService() {
	s.bodyLock.Lock()
	defer s.bodyLock.Unlock()
	s.held = make(chan struct{})
	DeferCleanup(s.ReleaseService)
}

func (s *guardSUT) ReleaseService() {
	s.bodyLock.Lock()
	defer s.bodyLock.Unlock()
	if s.held != nil {
		close(s.held)
		s.held = nil
	}
}

func (s *guardSUT) SendInBackground(v ring.Version) {
	go s.serve(data(), data().Size(), map[string][]string{s.versionHeader: {version(v)}})
}

// FenceCallInBackground sends a fence call at v and gives its answer when
// it comes.
func (s *guardSUT) FenceCallInBackground(v ring.Version) <-chan int {
	answer := make(chan int, 1)
	go func() {
		code, _ := s.serve(fenceCall(), 0, map[string][]string{s.versionHeader: {version(v)}})
		answer <- code
	}()
	return answer
}

func (s *guardSUT) FenceCallOfUnknownLength(v ring.Version) int {
	code, _ := s.serve(fenceCall(), -1, map[string][]string{s.versionHeader: {version(v)}})
	return code
}

func (s *guardSUT) SendOfUnknownLength(v ring.Version) int {
	code, _ := s.serve(data(), -1, map[string][]string{s.versionHeader: {version(v)}})
	return code
}

// SendWithBrokenBody sends a request of unknown length whose connection
// breaks before the first byte.
func (s *guardSUT) SendWithBrokenBody(v ring.Version) int {
	request := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/traces", iotest.ErrReader(errConnectionReset))
	request.ContentLength = -1
	request.Header.Set(s.versionHeader, version(v))
	reply := httptest.NewRecorder()
	s.handler.ServeHTTP(reply, request)
	return reply.Code
}

// FenceCallWithUnreadableBody sends a request that says it is empty
// (length 0) over a connection that breaks if anyone reads from it.
func (s *guardSUT) FenceCallWithUnreadableBody(v ring.Version) int {
	request := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/traces", iotest.ErrReader(errConnectionReset))
	request.ContentLength = 0
	request.Header.Set(s.versionHeader, version(v))
	reply := httptest.NewRecorder()
	s.handler.ServeHTTP(reply, request)
	return reply.Code
}

func (s *guardSUT) ServiceRead() string {
	s.bodyLock.Lock()
	defer s.bodyLock.Unlock()
	return s.lastBody
}

func (s *guardSUT) ServiceGot() int { return int(s.served.Load()) }

// OlderPassedAfterFence races n senders still on version 8 against a fence
// call at 9, and counts the requests sent after the fence call was
// answered that still passed.
func (s *guardSUT) OlderPassedAfterFence(n int) int64 {
	var answered atomic.Bool
	var late atomic.Int64
	var senders sync.WaitGroup
	start := make(chan struct{})
	for range n {
		senders.Go(func() {
			<-start
			sentAfterFence := answered.Load()
			request := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/traces", data())
			request.Header.Set(s.versionHeader, "8")
			reply := httptest.NewRecorder()
			s.handler.ServeHTTP(reply, request)
			if sentAfterFence && reply.Code == http.StatusOK {
				late.Add(1)
			}
		})
	}
	close(start)
	fence := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/traces", fenceCall())
	fence.Header.Set(s.versionHeader, "9")
	s.handler.ServeHTTP(httptest.NewRecorder(), fence)
	answered.Store(true)
	senders.Wait()
	return late.Load()
}

func (s *guardSUT) do(body *strings.Reader, headers map[string][]string) int {
	code, reply := s.serve(body, body.Size(), headers)
	s.lastToken = reply.Get(s.tokenHeader)
	s.lastFloor = reply.Get(s.versionHeader)
	return code
}

// serve sends one request with the given length (-1: unknown, as after the
// Collector unpacks a compressed body) and gives the reply code and headers.
func (s *guardSUT) serve(body *strings.Reader, length int64, headers map[string][]string) (int, http.Header) {
	request := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/traces", body)
	request.ContentLength = length
	for name, values := range headers {
		for _, value := range values {
			request.Header.Add(name, value)
		}
	}
	reply := httptest.NewRecorder()
	s.handler.ServeHTTP(reply, request)
	return reply.Code, reply.Header()
}

// data is the body of a data request; a fence call has none.
func data() *strings.Reader      { return strings.NewReader("telemetry") }
func fenceCall() *strings.Reader { return strings.NewReader("") }

func version(v ring.Version) string { return strconv.FormatUint(uint64(v), 10) }

var errConnectionReset = errors.New("connection reset")
