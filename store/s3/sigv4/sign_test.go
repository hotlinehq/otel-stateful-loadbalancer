package sigv4_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/sigv4"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The examples in AWS's S3 guide, "Signature calculations for the
// Authorization header: transferring payload in a single chunk", signed
// with its example keys on 24 May 2013; botocore, the AWS SDK for Python,
// gives the same signatures.
var _ = Describe("Signing a request", func() {
	var sut *signSUT
	BeforeEach(func() { sut = forSigning() })

	It("signs AWS's example of reading part of an object", func() {
		sut.Request(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", "")
		sut.WithHeader("Range", "bytes=0-9")
		sut.Sign()
		Expect(sut.Authorization()).To(Equal("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
			"SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"))
	})

	It("signs AWS's example of writing an object, with a character in its name that AWS escapes and Go does not", func() {
		sut.Request(http.MethodPut, "https://examplebucket.s3.amazonaws.com/test$file.text", "Welcome to Amazon S3.")
		sut.WithHeader("Date", "Fri, 24 May 2013 00:00:00 GMT")
		sut.WithHeader("X-Amz-Storage-Class", "REDUCED_REDUNDANCY")
		sut.Sign()
		Expect(sut.Authorization()).To(HaveSuffix("SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class, " +
			"Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"))
		Expect(sut.SentPath()).To(Equal("/test%24file.text"))
		Expect(sut.Header("X-Amz-Content-Sha256")).To(Equal("44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072"))
	})

	It("keeps exactly letters, digits and - . _ ~ as they are, and escapes the characters just outside each range", func() {
		sut.Request(http.MethodGet, "https://examplebucket.s3.amazonaws.com/%40AZ%5B%60az%7B%2F09%3A-._~", "")
		sut.Sign()
		Expect(sut.SentPath()).To(Equal("/%40AZ%5B%60az%7B/09%3A-._~"))
	})

	It("signs AWS's example of listing objects, with its query sorted", func() {
		sut.Request(http.MethodGet, "https://examplebucket.s3.amazonaws.com/?prefix=J&max-keys=2", "")
		sut.Sign()
		Expect(sut.Authorization()).To(HaveSuffix("Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"))
	})

	It("signs the date and the body's hash it adds, and a header's spaces as one", func() {
		sut.Request(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", "")
		sut.WithHeader("Range", "  bytes=0-9  ")
		sut.Sign()
		Expect(sut.Authorization()).To(HaveSuffix("Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"))
		Expect(sut.Header("X-Amz-Date")).To(Equal("20130524T000000Z"))
	})

	It("sends and signs the session token of short-lived keys", func() {
		sut.Request(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", "")
		sut.WithSessionToken("the-token")
		sut.Sign()
		Expect(sut.Header("X-Amz-Security-Token")).To(Equal("the-token"))
		Expect(sut.Authorization()).To(ContainSubstring("SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token,"))
	})

	It("signs with the host the request names, when it differs from its address", func() {
		sut.Request(http.MethodGet, "https://127.0.0.1/test.txt", "")
		sut.WithHost("examplebucket.s3.amazonaws.com")
		sut.WithHeader("Range", "bytes=0-9")
		sut.Sign()
		Expect(sut.Authorization()).To(HaveSuffix("Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"))
	})

	It("signs a query the same however its parameters are ordered or escaped", func() {
		sut.Request(http.MethodGet, "https://examplebucket.s3.amazonaws.com/?b=2&a=x/y&b=1", "")
		sut.Sign()
		Expect(sut.Authorization()).To(Equal(sut.AuthorizationOfQuery("a=x%2Fy&b=1&b=2")))
	})
})

type signSUT struct {
	request *http.Request
	body    string
	keys    sigv4.Keys
}

// forSigning signs with the example keys of AWS's guide, kept in
// testdata with the other examples' inputs: they sign nothing real.
func forSigning() *signSUT {
	text, err := os.ReadFile(filepath.Join("testdata", "aws-example-keys.txt"))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	id, secret, found := strings.Cut(strings.TrimSpace(string(text)), " ")
	Expect(found).WithOffset(1).To(BeTrue())
	return &signSUT{keys: sigv4.Keys{ID: id, Secret: secret}}
}

func (s *signSUT) Request(method, address, body string) {
	request, err := http.NewRequestWithContext(context.Background(), method, address, bytes.NewBufferString(body))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.request, s.body = request, body
}

func (s *signSUT) WithHeader(name, value string) { s.request.Header.Set(name, value) }

func (s *signSUT) WithHost(host string) { s.request.Host = host }

func (s *signSUT) WithSessionToken(token string) { s.keys.Token = token }

// Sign signs as at midnight of 24 May 2013, in us-east-1, for S3.
func (s *signSUT) Sign() {
	sigv4.Sign(s.request, []byte(s.body), s.keys, "us-east-1", "s3", time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC))
}

func (s *signSUT) Authorization() string { return s.request.Header.Get("Authorization") }

func (s *signSUT) Header(name string) string { return s.request.Header.Get(name) }

// SentPath is the path as the request puts it on the wire.
func (s *signSUT) SentPath() string { return s.request.URL.EscapedPath() }

// AuthorizationOfQuery signs a GET of the bucket with query, so a test can
// compare two ways of writing one query.
func (s *signSUT) AuthorizationOfQuery(query string) string {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://examplebucket.s3.amazonaws.com/?"+query, nil)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	sigv4.Sign(request, nil, s.keys, "us-east-1", "s3", time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC))
	return request.Header.Get("Authorization")
}
