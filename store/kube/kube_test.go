package kube_test

import (
	"context"
	"fmt"
	"os"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The Kubernetes store, against a real Kubernetes API server: the state in
// one ConfigMap, the proposer role in one Lease, and a receiver gone only
// when its pod object is deleted (docs/decisions/store.md, decisions 14
// and 15).
var _ = Describe("The Kubernetes store", Ordered, func() {
	// One API server for every test, as starting one takes seconds; each
	// test has a namespace of its own.
	var server *apiServer
	BeforeAll(func() { server = startAPIServer() })

	storetest.ItKeepsTheStorePromises(func() storetest.Subject {
		sut := server.forNamespaceWithPods("r-0", "r-1", "r-2")
		sut.StartAtRing(8, "r-0", "r-1", "r-2")
		return storetest.Subject{
			Store: sut.Process("first"), SecondProcess: sut.Process("second"),
			DeleteReceiver: sut.DeletePod, CreateReceiver: sut.CreatePod,
		}
	})

	Context("with no ring written yet", func() {
		var sut *kubeSUT
		BeforeEach(func() { sut = server.forNamespaceWithPods() })

		It("reads an empty state, and writes the first ring", func() {
			Expect(sut.Read()).To(Equal(store.State{}))
			sut.StartAtRing(1, "r-0")
			Expect(sut.Read()).To(Equal(store.State{Current: 1, Receivers: []string{"r-0"}}))
		})

		It("lets only one of two processes write the first ring", func() {
			first, second := sut.Process("first"), sut.Process("second")
			to, err := store.Propose(store.State{}, []string{"r-0"})
			Expect(err).NotTo(HaveOccurred())
			Expect(first.Swap(context.Background(), store.State{}, to)).To(Succeed())
			Expect(second.Swap(context.Background(), store.State{}, to)).To(MatchError(store.ErrConflict))
		})
	})

	Context("when it cannot reach the Kubernetes API server", func() {
		It("gives the API server's error, never a state or a guess", func() {
			sut := server.forNamespaceWithPods()
			process := sut.UnreachableProcess()
			_, err := process.Read(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(process.Swap(context.Background(), store.State{}, store.State{Next: 1})).NotTo(Succeed())
			_, err = process.Watch(context.Background())
			Expect(err).To(HaveOccurred())
			_, err = process.Gone(context.Background(), []string{"r-0"})
			Expect(err).To(HaveOccurred())
		})
	})

	Context("without a name for this process", func() {
		It("refuses to bid for the proposer role, as the Lease could not say who holds it", func() {
			_, err := server.forNamespaceWithPods().Process("").BecomeProposer(context.Background())
			Expect(err).To(HaveOccurred())
		})
	})

	Context("with a state it cannot read", func() {
		It("refuses to read it, rather than guess a ring", func() {
			sut := server.forNamespaceWithPods()
			sut.WriteConfigMap(map[string]string{"state": "not a state"})
			Expect(sut.TryRead()).To(MatchError(kube.ErrUnreadable))
		})
	})
})

// apiServer is a real Kubernetes API server, run by envtest. make test
// downloads it and names its folder in KUBEBUILDER_ASSETS.
type apiServer struct {
	config     *rest.Config
	namespaces int
}

func startAPIServer() *apiServer {
	Expect(os.Getenv("KUBEBUILDER_ASSETS")).WithOffset(1).NotTo(BeEmpty(), "run make test, which downloads the Kubernetes API server for tests")
	environment := &envtest.Environment{}
	config, err := environment.Start()
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	DeferCleanup(environment.Stop)
	return &apiServer{config: config}
}

type kubeSUT struct {
	config    *rest.Config
	client    kubernetes.Interface
	namespace string
}

// forNamespaceWithPods makes a namespace of its own, with a pod for each
// receiver name.
func (a *apiServer) forNamespaceWithPods(pods ...string) *kubeSUT {
	a.namespaces++
	s := &kubeSUT{config: a.config, client: kubernetes.NewForConfigOrDie(a.config), namespace: fmt.Sprintf("ring-%d", a.namespaces)}
	_, err := s.client.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: s.namespace}}, metav1.CreateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	for _, pod := range pods {
		s.CreatePod(pod)
	}
	return s
}

// Process is one sender's view of the store, with its own client.
func (s *kubeSUT) Process(identity string) *kube.Store {
	return kube.New(kubernetes.NewForConfigOrDie(s.config), s.namespace, "latency", identity)
}

// StartAtRing writes rings one by one up to version with receivers, as
// a store's history would, so the versions only go up.
func (s *kubeSUT) StartAtRing(version ring.Version, receivers ...string) {
	writer := s.Process("setup")
	for {
		from, err := writer.Read(context.Background())
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		if from.Current == version {
			return
		}
		list := receivers
		if from.Current+1 < version {
			list = []string{fmt.Sprintf("setup-%d", from.Current)}
		}
		proposed, err := store.Propose(from, list)
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		Expect(writer.Swap(context.Background(), from, proposed)).WithOffset(1).To(Succeed())
		fenced := map[string]ring.Version{}
		for _, receiver := range from.Receivers {
			fenced[receiver] = proposed.Next
		}
		committed, err := store.Commit(proposed, fenced, nil)
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		Expect(writer.Swap(context.Background(), proposed, committed)).WithOffset(1).To(Succeed())
	}
}

// UnreachableProcess is a process whose API server does not answer.
func (s *kubeSUT) UnreachableProcess() *kube.Store {
	return kube.New(kubernetes.NewForConfigOrDie(&rest.Config{Host: "http://127.0.0.1:1"}), s.namespace, "latency", "unreachable")
}

func (s *kubeSUT) TryRead() error {
	_, err := s.Process("reader").Read(context.Background())
	return err
}

func (s *kubeSUT) Read() store.State {
	state, err := s.Process("reader").Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return state
}

// WriteConfigMap writes the store's ConfigMap with data, as someone
// editing it by hand would.
func (s *kubeSUT) WriteConfigMap(data map[string]string) {
	_, err := s.client.CoreV1().ConfigMaps(s.namespace).Create(context.Background(),
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "latency"}, Data: data}, metav1.CreateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

func (s *kubeSUT) CreatePod(name string) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "receiver", Image: "receiver"}}},
	}
	_, err := s.client.CoreV1().Pods(s.namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// DeletePod deletes a pod at once, as the kubelet does once it stopped.
func (s *kubeSUT) DeletePod(name string) {
	now := int64(0)
	err := s.client.CoreV1().Pods(s.namespace).Delete(context.Background(), name, metav1.DeleteOptions{GracePeriodSeconds: &now})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}
