package statefulloadbalancingexporter_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/s3test"
	"go.opentelemetry.io/collector/config/configopaque"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter with its ring in an S3 bucket (docs/decisions/store.md,
// decision 29), against a fake S3 service that runs inside the test.
var _ = Describe("The exporter with its ring in S3", func() {
	Context("over http, with two static receivers", func() {
		var sut *exporterSUT
		BeforeEach(func() { sut = forExporterInS3() })

		It("writes the first ring to the bucket, and sends each key to its one owner", func() {
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.WrongOwners()).To(BeEmpty())
			Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
			Expect(sut.RingInUse()).To(Equal(ring.Version(1)))
		})

		It("changes the ring when the list of receivers changes, and the old receivers refuse the old version", func() {
			sut.RestartWith(1, 2)
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.WrongOwners()).To(BeEmpty())
			Expect(sut.Versions()).To(ConsistOf(ring.Version(2)))
			Expect(sut.Admits(0, 1)).To(BeFalse())
		})

		It("finds its ring in the bucket after a restart", func() {
			sut.RestartWith(0, 1)
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
		})
	})

	Context("when the service stops answering", func() {
		It("logs that it cannot reach the proposer lease, so the operator learns why no ring changes", func() {
			sut := forExporterInS3()
			sut.inS3.Fail()
			Eventually(sut.Logged).WithTimeout(10 * time.Second).Should(ContainElement(ContainSubstring("cannot reach the proposer lease")))
		})
	})

	Context("starting", func() {
		It("fails when the service does not answer, rather than run without a ring", func() {
			Expect(startWith(inS3("http://127.0.0.1:1", "key", "secret"))).NotTo(Succeed())
		})

		It("fails with an endpoint that is not an address, should the config not have been checked", func() {
			Expect(startWith(inS3("minio:9000", "key", "secret"))).To(MatchError(s3.ErrEndpoint))
		})

		It("follows no redirect, so its signed calls never go to another host", func() {
			Expect(startWith(inS3(startRedirector(startS3("").URL()), "test-key", "test-secret"))).To(MatchError(ContainSubstring("307")))
		})

		It("fails with no key and no AWS role in the pod, rather than call unsigned", func() {
			GinkgoT().Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
			GinkgoT().Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "")
			Expect(startWith(inS3(startS3("").URL(), "", ""))).To(MatchError(ContainSubstring("store.s3")))
		})

		It("signs with the keys of the pod's AWS role when the config has none", func() {
			bucket := startS3("session-1")
			GinkgoT().Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
			GinkgoT().Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", startPodIdentityAgent()+"/v1/credentials")
			GinkgoT().Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "")
			Expect(startWith(inS3(bucket.URL(), "", ""))).To(Succeed())
		})
	})
})

// s3FilePath is where the exporter's tests keep the ring in the bucket.
const s3FilePath = "rings/team-a/latency.json"

// forExporterInS3 runs a traces exporter over http with receivers 0 and
// 1, its ring in a bucket of its own.
func forExporterInS3() *exporterSUT {
	bucket := startS3("")
	sut := newExporterSUT(newMemoryStorage(), 0, "http", []string{"traces"}, inS3(bucket.URL(), "test-key", "test-secret"), []string{"route"})
	sut.inS3 = bucket
	sut.run()
	return sut
}

// inS3 keeps the ring in the bucket ring-store of the service at address,
// with the bucket in the path, signing with key and secret.
func inS3(address, key, secret string) func(*statefulloadbalancingexporter.Config) {
	return func(c *statefulloadbalancingexporter.Config) {
		c.Store.InMemory = nil
		c.Store.S3 = &statefulloadbalancingexporter.S3StoreConfig{
			Bucket: "ring-store", FilePath: s3FilePath, Region: "us-east-1", Endpoint: address, ForcePathStyle: true,
			AccessKeyID: key, SecretAccessKey: configopaque.String(secret),
		}
	}
}

// startS3 starts a fake S3 service with the bucket ring-store, taking
// calls signed with test-key, or with role-key and session token when
// token is set.
func startS3(token string) *s3test.Server {
	key := "test-key"
	if token != "" {
		key = "role-key"
	}
	server := s3test.Start("ring-store", key, token)
	DeferCleanup(server.Close)
	return server
}

// startRedirector starts a service that sends every call on to target.
func startRedirector(target string) string {
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", target)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	DeferCleanup(redirector.Close)
	return redirector.URL
}

// startPodIdentityAgent starts a fake EKS Pod Identity agent on this
// machine, handing out role-key with session-1 for an hour.
func startPodIdentityAgent() string {
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"AccessKeyId":"role-key","SecretAccessKey":"role-secret","Token":"session-1","Expiration":%q}`,
			time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	DeferCleanup(agent.Close)
	return agent.URL
}
