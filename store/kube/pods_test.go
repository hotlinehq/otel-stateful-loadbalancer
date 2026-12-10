package kube_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The receivers in Kubernetes: the pods a service selects, named in the
// ring by pod name, reached by pod IP, and gone only when the pod object
// is deleted (docs/decisions/exporter.md, decisions 11, 16 and 17).
var _ = Describe("The pods of a service", Ordered, func() {
	var server *apiServer
	BeforeAll(func() { server = startAPIServer() })

	Context("with a service selecting r-0 and r-1", func() {
		var sut *podsSUT
		BeforeEach(func() {
			sut = server.forService("latency", "r-0", "r-1")
			sut.CreateOtherPod("not-a-receiver")
			sut.Watch()
		})

		It("wants the pods the service selects, by name", func() {
			Eventually(sut.Wanted).Should(Equal([]string{"r-0", "r-1"}))
		})

		It("follows pods as they are created and deleted", func() {
			sut.CreatePod("r-2")
			Eventually(sut.Wanted).Should(Equal([]string{"r-0", "r-1", "r-2"}))
			sut.DeletePod("r-0")
			Eventually(sut.Wanted).Should(Equal([]string{"r-1", "r-2"}))
		})

		It("no longer wants a pod that is being deleted, though it is not gone yet", func() {
			sut.StartDeletingPod("r-1")
			Eventually(sut.Wanted).Should(Equal([]string{"r-0"}))
			Expect(sut.Gone("r-1")).To(BeEmpty())
		})

		It("gives a pod's IP once it has one", func() {
			Expect(sut.IP("r-0")).To(BeEmpty())
			sut.GivePodIP("r-0", "10.0.0.5")
			Eventually(sut.IP).WithArguments("r-0").Should(Equal("10.0.0.5"))
			Expect(sut.IP("r-9")).To(BeEmpty())
		})

		It("says a receiver is gone only once its pod object is deleted", func() {
			sut.DeletePod("r-1")
			Expect(sut.Gone("r-0", "r-1", "r-2")).To(Equal([]string{"r-1", "r-2"}))
		})

		It("neither wants nor waits for a pod that finished, as an evicted pod does", func() {
			sut.FinishPod("r-1", corev1.PodFailed)
			Eventually(sut.Wanted).Should(Equal([]string{"r-0"}))
			Expect(sut.Gone("r-0", "r-1")).To(Equal([]string{"r-1"}))
		})

		It("counts a pod that completed as gone too", func() {
			sut.FinishPod("r-0", corev1.PodSucceeded)
			Expect(sut.Gone("r-0", "r-1")).To(Equal([]string{"r-0"}))
		})

		It("no longer counts a receiver as gone once a pod of its name is created again", func() {
			sut.DeletePod("r-1")
			sut.CreatePod("r-1")
			Expect(sut.Gone("r-0", "r-1")).To(BeEmpty())
		})
	})

	Context("when the pods cannot be followed", func() {
		It("refuses a service that selects no pods by label", func() {
			sut := server.forServiceWithoutSelector("latency")
			Expect(sut.TryWatch()).To(MatchError(kube.ErrNoSelector))
		})

		It("refuses a service that does not exist", func() {
			sut := server.forService("latency")
			Expect(sut.TryWatchService("missing")).To(HaveOccurred())
		})

		It("gives up when its context ends before the service is read", func() {
			sut := server.forService("latency")
			Expect(sut.TryWatchStopped()).To(MatchError(context.Canceled))
		})

		It("gives up waiting for the first list of pods when its context ends", func() {
			sut := server.forService("latency")
			Expect(sut.TryWatchStoppedWhileListing()).To(MatchError(context.Canceled))
		})

		It("fails at once when it may not list the pods, rather than wait forever", func() {
			sut := server.forService("latency")
			Expect(sut.TryWatchWithoutPodRights()).To(Satisfy(apierrors.IsForbidden))
		})

		It("gives the API server's error when it cannot reach it", func() {
			sut := server.forService("latency").Unreachable()
			Expect(sut.TryWatch()).To(HaveOccurred())
			Expect(sut.TryGone("r-0")).To(HaveOccurred())
		})
	})
})

// podsSUT is a namespace with a service and its pods, and the Pods that
// follow them.
type podsSUT struct {
	config    *rest.Config
	client    kubernetes.Interface
	namespace string
	service   string
	pods      *kube.Pods
}

// forService makes a namespace of its own with a service selecting
// app=receiver, and a selected pod for each name.
func (a *apiServer) forService(service string, pods ...string) *podsSUT {
	s := a.forServiceWith(service, map[string]string{"app": "receiver"})
	for _, pod := range pods {
		s.CreatePod(pod)
	}
	return s
}

func (a *apiServer) forServiceWithoutSelector(service string) *podsSUT {
	return a.forServiceWith(service, nil)
}

func (a *apiServer) forServiceWith(service string, selector map[string]string) *podsSUT {
	client := a.newNamespace()
	s := &podsSUT{config: a.config, client: client, namespace: a.lastNamespace(), service: service}
	_, err := client.CoreV1().Services(s.namespace).Create(context.Background(), &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: service},
		Spec:       corev1.ServiceSpec{Selector: selector, Ports: []corev1.ServicePort{{Port: 4318}}},
	}, metav1.CreateOptions{})
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	s.pods = kube.NewPods(client, s.namespace, service)
	return s
}

// Unreachable makes the Pods talk to an API server that does not answer.
func (s *podsSUT) Unreachable() *podsSUT {
	s.pods = kube.NewPods(kubernetes.NewForConfigOrDie(&rest.Config{Host: "http://127.0.0.1:1"}), s.namespace, s.service)
	return s
}

// Watch starts following the pods until the test ends.
func (s *podsSUT) Watch() { Expect(s.TryWatch()).WithOffset(1).To(Succeed()) }

func (s *podsSUT) TryWatch() error {
	ctx, stop := context.WithCancel(context.Background())
	DeferCleanup(stop)
	return s.pods.Watch(ctx)
}

func (s *podsSUT) TryWatchService(service string) error {
	return kube.NewPods(s.client, s.namespace, service).Watch(context.Background())
}

// TryWatchStopped starts following with a context that has already ended.
func (s *podsSUT) TryWatchStopped() error {
	ctx, stop := context.WithCancel(context.Background())
	stop()
	return s.pods.Watch(ctx)
}

// TryWatchStoppedWhileListing ends the context when the informer first
// lists the pods, after the one-pod list that checks the rights, and
// lets that list fail.
func (s *podsSUT) TryWatchStoppedWhileListing() error {
	ctx, stop := context.WithCancel(context.Background())
	config := rest.CopyConfig(s.config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripper(func(request *http.Request) (*http.Response, error) {
			if strings.HasSuffix(request.URL.Path, "/pods") && request.URL.Query().Get("limit") != "1" {
				stop()
				return nil, context.Canceled
			}
			return next.RoundTrip(request)
		})
	})
	return kube.NewPods(kubernetes.NewForConfigOrDie(config), s.namespace, s.service).Watch(ctx)
}

// TryWatchWithoutPodRights follows as a sender whose account may read the
// service but not list or watch pods. It gives up after a few seconds.
func (s *podsSUT) TryWatchWithoutPodRights() error {
	config := rest.CopyConfig(s.config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripper(func(request *http.Request) (*http.Response, error) {
			if strings.HasSuffix(request.URL.Path, "/pods") {
				return forbidden(request), nil
			}
			return next.RoundTrip(request)
		})
	})
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	return kube.NewPods(kubernetes.NewForConfigOrDie(config), s.namespace, s.service).Watch(ctx)
}

// forbidden is the API server's answer to a request the account may not
// make.
func forbidden(request *http.Request) *http.Response {
	body := `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`
	return &http.Response{
		StatusCode: http.StatusForbidden,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    request,
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (r roundTripper) RoundTrip(request *http.Request) (*http.Response, error) { return r(request) }

func (s *podsSUT) Wanted() []string { return s.pods.Wanted() }

func (s *podsSUT) IP(name string) string { return s.pods.IP(name) }

func (s *podsSUT) Gone(names ...string) []string {
	gone, err := s.TryGoneList(names)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return gone
}

func (s *podsSUT) TryGone(names ...string) error {
	_, err := s.TryGoneList(names)
	return err
}

func (s *podsSUT) TryGoneList(names []string) ([]string, error) {
	return s.pods.Gone(context.Background(), names)
}

// CreatePod makes a pod the service selects.
func (s *podsSUT) CreatePod(name string) {
	s.createPod(name, map[string]string{"app": "receiver"})
}

// CreateOtherPod makes a pod the service does not select.
func (s *podsSUT) CreateOtherPod(name string) {
	s.createPod(name, map[string]string{"app": "other"})
}

func (s *podsSUT) createPod(name string, labels map[string]string) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "receiver", Image: "receiver"}}},
	}
	_, err := s.client.CoreV1().Pods(s.namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
}

// DeletePod deletes a pod at once, as the kubelet does once it stopped.
func (s *podsSUT) DeletePod(name string) {
	now := int64(0)
	err := s.client.CoreV1().Pods(s.namespace).Delete(context.Background(), name, metav1.DeleteOptions{GracePeriodSeconds: &now})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// StartDeletingPod asks to delete a pod that a finalizer keeps, as a pod
// still shutting down is kept: marked for deletion, but still there.
func (s *podsSUT) StartDeletingPod(name string) {
	pod, err := s.client.CoreV1().Pods(s.namespace).Get(context.Background(), name, metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	pod.Finalizers = []string{"test/keep"}
	_, err = s.client.CoreV1().Pods(s.namespace).Update(context.Background(), pod, metav1.UpdateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.DeletePod(name)
	DeferCleanup(func() {
		pod, err := s.client.CoreV1().Pods(s.namespace).Get(context.Background(), name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		pod.Finalizers = nil
		_, err = s.client.CoreV1().Pods(s.namespace).Update(context.Background(), pod, metav1.UpdateOptions{})
		Expect(err).NotTo(HaveOccurred())
	})
}

// FinishPod sets a pod's phase to Failed or Succeeded, as the kubelet
// does once every container stopped for good.
func (s *podsSUT) FinishPod(name string, phase corev1.PodPhase) {
	pod, err := s.client.CoreV1().Pods(s.namespace).Get(context.Background(), name, metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	pod.Status.Phase = phase
	_, err = s.client.CoreV1().Pods(s.namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// GivePodIP sets a pod's IP, as the kubelet does once the pod runs.
func (s *podsSUT) GivePodIP(name, ip string) {
	pod, err := s.client.CoreV1().Pods(s.namespace).Get(context.Background(), name, metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	pod.Status.PodIP = ip
	_, err = s.client.CoreV1().Pods(s.namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}
