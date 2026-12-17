package kubetest_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube/kubetest"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The fake API server's answers to what client-go never sends it in the
// store's tests: requests it does not serve, broken requests, and a watch
// that starts from a version. The store's own tests drive the rest.
var _ = Describe("The fake Kubernetes API server", func() {
	var sut *serverSUT
	BeforeEach(func() { sut = forServer() })

	It("answers NotFound for a path that names nothing it keeps", func() {
		for _, path := range []string{
			"/healthz", "/api/v1", "/api/v1/secrets",
			"/api/v1/namespaces/ring/pods/r-0/log", "/api/v1/namespaces/ring/pods/r-0/status/more",
		} {
			Expect(sut.Send(http.MethodGet, path, "")).To(Equal("NotFound"), path)
		}
	})

	It("refuses a method it does not serve", func() {
		Expect(sut.Send(http.MethodPatch, "/api/v1/namespaces/ring/configmaps/latency", "{}")).To(Equal("MethodNotAllowed"))
	})

	It("refuses a selector it cannot read", func() {
		Expect(sut.Send(http.MethodGet, "/api/v1/namespaces/ring/pods?labelSelector=a%3D%3D%3D", "")).To(Equal("BadRequest"))
		Expect(sut.Send(http.MethodGet, "/api/v1/namespaces/ring/pods?fieldSelector=a", "")).To(Equal("BadRequest"))
		Expect(sut.Send(http.MethodGet, "/api/v1/namespaces/ring/pods?watch=true&fieldSelector=a", "")).To(Equal("BadRequest"))
	})

	It("refuses a body that is not a Kubernetes object", func() {
		Expect(sut.Send(http.MethodPost, "/api/v1/namespaces/ring/configmaps", "not an object")).To(Equal("BadRequest"))
		sut.CreateConfigMap("latency")
		Expect(sut.Send(http.MethodPut, "/api/v1/namespaces/ring/configmaps/latency", "not an object")).To(Equal("BadRequest"))
	})

	It("refuses to create an object twice", func() {
		sut.CreateConfigMap("latency")
		Expect(sut.Send(http.MethodPost, "/api/v1/namespaces/ring/configmaps", configMap("latency"))).To(Equal("AlreadyExists"))
	})

	It("answers NotFound when asked to change an object it does not have", func() {
		Expect(sut.Send(http.MethodPut, "/api/v1/namespaces/ring/configmaps/latency", configMap("latency"))).To(Equal("NotFound"))
		Expect(sut.Send(http.MethodDelete, "/api/v1/namespaces/ring/configmaps/latency", "")).To(Equal("NotFound"))
	})

	It("keeps the version of an update that changes nothing, as the real server does", func() {
		created := sut.CreateConfigMap("latency")
		Expect(sut.UpdateConfigMap("latency")).To(Equal(created))
	})

	It("replays the changes after a version to a watch that starts from it", func() {
		from := sut.CreateConfigMap("latency")
		sut.CreateConfigMap("other")
		Expect(sut.FirstWatchedFrom("/api/v1/namespaces/ring/configmaps", from)).To(Equal("ADDED other"))
	})
})

// serverSUT is a fake API server, driven with plain HTTP requests.
type serverSUT struct {
	client *http.Client
	host   string
}

func forServer() *serverSUT {
	server := kubetest.Start()
	DeferCleanup(server.Close)
	config := server.Config()
	transport, err := rest.TransportFor(config)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return &serverSUT{client: &http.Client{Transport: transport}, host: config.Host}
}

// Send makes a request and gives the reason of the Status it answers
// with, or "" for an answer that is not one.
func (s *serverSUT) Send(method, path, body string) string {
	answer := s.do(method, path, body)
	var status struct {
		Kind   string `json:"kind"`
		Reason string `json:"reason"`
	}
	Expect(json.Unmarshal(answer, &status)).WithOffset(1).To(Succeed())
	return status.Reason
}

// CreateConfigMap creates one in namespace ring, and gives its version.
func (s *serverSUT) CreateConfigMap(name string) string {
	var created corev1.ConfigMap
	Expect(json.Unmarshal(s.do(http.MethodPost, "/api/v1/namespaces/ring/configmaps", configMap(name)), &created)).WithOffset(1).To(Succeed())
	return created.ResourceVersion
}

// UpdateConfigMap writes one in namespace ring again, unchanged, and
// gives the version it then has.
func (s *serverSUT) UpdateConfigMap(name string) string {
	var updated corev1.ConfigMap
	Expect(json.Unmarshal(s.do(http.MethodPut, "/api/v1/namespaces/ring/configmaps/"+name, configMap(name)), &updated)).WithOffset(1).To(Succeed())
	return updated.ResourceVersion
}

// FirstWatchedFrom starts a watch from version and gives its first event
// as its type and the object's name.
func (s *serverSUT) FirstWatchedFrom(path, version string) string {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.host+path+"?watch=true&resourceVersion="+version, nil)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	reply, err := s.client.Do(request)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	defer func() { _ = reply.Body.Close() }()
	line, err := bufio.NewReader(reply.Body).ReadBytes('\n')
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	var event struct {
		Type   string           `json:"type"`
		Object corev1.ConfigMap `json:"object"`
	}
	Expect(json.Unmarshal(line, &event)).WithOffset(1).To(Succeed())
	return event.Type + " " + event.Object.Name
}

func (s *serverSUT) do(method, path, body string) []byte {
	request, err := http.NewRequestWithContext(context.Background(), method, s.host+path, strings.NewReader(body))
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	request.Header.Set("Content-Type", "application/json")
	reply, err := s.client.Do(request)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	defer func() { _ = reply.Body.Close() }()
	var answer json.RawMessage
	Expect(json.NewDecoder(reply.Body).Decode(&answer)).WithOffset(2).To(Succeed())
	return answer
}

func configMap(name string) string {
	return `{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"` + name + `"}}`
}
