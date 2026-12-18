package s3test_test

import (
	"context"
	"net/http"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/s3test"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// What the fake refuses, as S3 would: the store's own tests cover what it
// answers.
var _ = Describe("The fake S3 service", func() {
	var sut *fakeSUT
	BeforeEach(func() { sut = forFake() })

	It("refuses a call that is not signed with its key", func() {
		Expect(sut.StatusOf(http.MethodGet, "/ring-store/state.json", false)).To(Equal(http.StatusForbidden))
	})

	It("answers that a bucket other than its own does not exist, and refuses a call of the bucket itself", func() {
		Expect(sut.StatusOf(http.MethodGet, "/other/state.json", true)).To(Equal(http.StatusNotFound))
		Expect(sut.StatusOf(http.MethodGet, "/ring-store/", true)).To(Equal(http.StatusBadRequest))
	})

	It("refuses a call the store never makes", func() {
		Expect(sut.StatusOf(http.MethodDelete, "/ring-store/state.json", true)).To(Equal(http.StatusMethodNotAllowed))
	})

	It("writes a call with no condition blindly, over what is there, as S3 does", func() {
		Expect(sut.StatusOf(http.MethodPut, "/ring-store/state.json", true)).To(Equal(http.StatusOK))
		Expect(sut.StatusOf(http.MethodPut, "/ring-store/state.json", true)).To(Equal(http.StatusOK))
		Expect(sut.Object("state.json")).To(BeEmpty())
	})

	It("answers in memory, with no network, and makes no call whose caller already gave up, as over the network", func() {
		Expect(sut.StatusInMemoryOf(http.MethodPut, "/ring-store/state.json")).To(Equal(http.StatusOK))
		Expect(sut.TryInMemoryAfterGivingUp(http.MethodPut, "/ring-store/other.json")).To(MatchError(context.Canceled))
		Expect(sut.InMemoryObjectExists("other.json")).To(BeFalse())
	})

	It("counts every call, refused or not", func() {
		sut.StatusOf(http.MethodDelete, "/ring-store/state.json", true)
		Expect(sut.Calls()).To(BeEquivalentTo(1))
	})
})

// fakeSUT holds the fake twice: server over the network, inMemory with
// none.
type fakeSUT struct{ server, inMemory *s3test.Server }

func forFake() *fakeSUT {
	server := s3test.Start("ring-store", "test-key", "")
	DeferCleanup(server.Close)
	return &fakeSUT{server: server, inMemory: s3test.New("ring-store", "test-key", "")}
}

// StatusOf makes a call, with the headers of one signed with the fake's
// key when signed is true, and gives the status it answers.
func (s *fakeSUT) StatusOf(method, path string, signed bool) int {
	request, err := http.NewRequestWithContext(context.Background(), method, s.server.URL()+path, http.NoBody)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	if signed {
		request.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test-key/20261216/us-east-1/s3/aws4_request")
		// The hash of an empty body.
		request.Header.Set("X-Amz-Content-Sha256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
	}
	answer, err := http.DefaultClient.Do(request)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(answer.Body.Close()).WithOffset(1).To(Succeed())
	return answer.StatusCode
}

// StatusInMemoryOf makes a signed call to a service made with New, which
// answers in memory, and gives the status it answers.
func (s *fakeSUT) StatusInMemoryOf(method, path string) int {
	answer, err := s.inMemory.RoundTrip(signedCall(context.Background(), method, s.inMemory.URL()+path))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(answer.Body.Close()).WithOffset(1).To(Succeed())
	return answer.StatusCode
}

// TryInMemoryAfterGivingUp makes a signed call in memory whose caller
// gave up before it was made.
func (s *fakeSUT) TryInMemoryAfterGivingUp(method, path string) error {
	ctx, giveUp := context.WithCancel(context.Background())
	giveUp()
	answer, err := s.inMemory.RoundTrip(signedCall(ctx, method, s.inMemory.URL()+path))
	if err == nil {
		Expect(answer.Body.Close()).WithOffset(1).To(Succeed())
	}
	return err
}

func (s *fakeSUT) InMemoryObjectExists(key string) bool {
	_, ok := s.inMemory.Object(key)
	return ok
}

// signedCall is a call with the headers of one signed with the fake's key.
func signedCall(ctx context.Context, method, address string) *http.Request {
	request, err := http.NewRequestWithContext(ctx, method, address, http.NoBody)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	request.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test-key/20261216/us-east-1/s3/aws4_request")
	// The hash of an empty body.
	request.Header.Set("X-Amz-Content-Sha256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
	return request
}

func (s *fakeSUT) Calls() int64 { return s.server.Calls() }

// Object is the body stored at key; it fails the test when there is none.
func (s *fakeSUT) Object(key string) []byte {
	body, ok := s.server.Object(key)
	Expect(ok).WithOffset(1).To(BeTrue(), "no object at %s", key)
	return body
}
