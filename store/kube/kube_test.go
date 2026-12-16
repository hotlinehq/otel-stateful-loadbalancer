package kube_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube/kubetest"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The Kubernetes store, against a fake Kubernetes API server: the state in
// one ConfigMap and the proposer role in one Lease (docs/decisions/store.md,
// decisions 14 and 15).
var _ = Describe("The Kubernetes store", Ordered, func() {
	// One API server for every test, as starting one takes seconds; each
	// test has a namespace of its own.
	var server *apiServer
	BeforeAll(func() { server = startAPIServer() })

	storetest.ItKeepsTheStorePromises(func() storetest.Subject {
		sut := server.forNamespace()
		sut.StartAtRing(8, "r-0", "r-1", "r-2")
		return storetest.Subject{Store: sut.Process("first"), SecondProcess: sut.Process("second")}
	})

	Context("with no ring written yet", func() {
		var sut *kubeSUT
		BeforeEach(func() { sut = server.forNamespace() })

		It("reads an empty state, and writes the first ring", func() {
			Expect(sut.Read()).To(Equal(store.State{}))
			sut.StartAtRing(1, "r-0")
			Expect(sut.Read()).To(Equal(store.State{Current: 1, Receivers: []string{"r-0"}, Shards: 64}))
		})

		It("lets only one of two processes write the first ring", func() {
			first, second := sut.Process("first"), sut.Process("second")
			to, err := store.Propose(store.State{}, []string{"r-0"}, 64)
			Expect(err).NotTo(HaveOccurred())
			Expect(first.Swap(context.Background(), store.State{}, to)).To(Succeed())
			Expect(second.Swap(context.Background(), store.State{}, to)).To(MatchError(store.ErrConflict))
		})
	})

	Context("when another process writes between its read and its update", func() {
		It("refuses the write as a conflict, as the API server refuses an update made from an old copy", func() {
			sut := server.forNamespace()
			sut.StartAtRing(1, "r-0")
			process := sut.ProcessOvertakenAtItsNextUpdate()
			from := sut.Read()
			to, err := store.Propose(from, []string{"r-0", "r-1"}, 64)
			Expect(err).NotTo(HaveOccurred())
			Expect(process.Swap(context.Background(), from, to)).To(MatchError(store.ErrConflict))
			Expect(sut.Read()).To(Equal(from))
		})
	})

	Context("when it cannot reach the Kubernetes API server", func() {
		It("gives the API server's error, never a state or a guess", func() {
			sut := server.forNamespace()
			process := sut.UnreachableProcess()
			_, err := process.Read(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(process.Swap(context.Background(), store.State{}, store.State{Next: 1})).NotTo(Succeed())
			_, err = process.Watch(context.Background())
			Expect(err).To(HaveOccurred())
		})
	})

	Context("when a read after a change fails", func() {
		It("reads again, so the sender still gets the new ring", func() {
			sut := server.forNamespace()
			sut.StartAtRing(1, "r-0")
			watch := sut.WatchFailingTwoReadsOf(`r-1`)
			sut.ReplaceConfigMap(map[string]string{"state": `{"current":2,"receivers":["r-1"]}`})
			Eventually(watch).WithTimeout(5 * time.Second).Should(Receive(HaveField("Current", ring.Version(2))))
		})
	})

	Context("without a name for this process", func() {
		It("refuses to bid for the proposer role, as the Lease could not say who holds it", func() {
			_, err := server.forNamespace().Process("").BecomeProposer(context.Background())
			Expect(err).To(HaveOccurred())
		})
	})

	Context("with a state it cannot read", func() {
		It("refuses to read it, rather than guess a ring", func() {
			sut := server.forNamespace()
			sut.WriteConfigMap(map[string]string{"state": "not a state"})
			Expect(sut.TryRead()).To(MatchError(kube.ErrUnreadable))
		})

		It("refuses a state that names no ring, as an empty object, rather than read it as no ring yet", func() {
			sut := server.forNamespace()
			sut.WriteConfigMap(map[string]string{"state": "{}"})
			Expect(sut.TryRead()).To(MatchError(kube.ErrUnreadable))
		})
	})
})

// apiServer is a fake Kubernetes API server (package kubetest): it
// answers the calls the store makes, and refuses an update made from an
// old copy, as the real one does.
type apiServer struct {
	config     *rest.Config
	namespaces int
}

// newNamespace makes a namespace no other test uses, and gives a client.
func (a *apiServer) newNamespace() kubernetes.Interface {
	a.namespaces++
	client := kubernetes.NewForConfigOrDie(a.config)
	_, err := client.CoreV1().Namespaces().Create(context.Background(),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: a.lastNamespace()}}, metav1.CreateOptions{})
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return client
}

func (a *apiServer) lastNamespace() string { return fmt.Sprintf("ring-%d", a.namespaces) }

func startAPIServer() *apiServer {
	server := kubetest.Start()
	DeferCleanup(server.Close)
	return &apiServer{config: server.Config()}
}

type kubeSUT struct {
	config    *rest.Config
	client    kubernetes.Interface
	namespace string
}

// forNamespace makes a namespace of its own.
func (a *apiServer) forNamespace() *kubeSUT {
	client := a.newNamespace()
	return &kubeSUT{config: a.config, client: client, namespace: a.lastNamespace()}
}

// Process is one sender's view of the store, with its own client.
func (s *kubeSUT) Process(identity string) *kube.Store {
	return kube.New(kubernetes.NewForConfigOrDie(s.config), s.namespace, "latency", identity, leaseTimes())
}

// leaseTimes are the Kubernetes defaults for a Lease, as the exporter
// passes them.
func leaseTimes() kube.LeaseTimes {
	return kube.LeaseTimes{Duration: 15 * time.Second, RenewDeadline: 10 * time.Second, RetryPeriod: 2 * time.Second}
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
		proposed, err := store.Propose(from, list, 64)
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
	return kube.New(kubernetes.NewForConfigOrDie(&rest.Config{Host: "http://127.0.0.1:1"}), s.namespace, "latency", "unreachable", leaseTimes())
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

// WatchFailingTwoReadsOf watches with a process whose first two reads of
// the ConfigMap holding text fail, as timeouts to the API server would:
// one for each event the informer may send, its first list and the
// change. It gives the states sent after the first.
func (s *kubeSUT) WatchFailingTwoReadsOf(text string) <-chan store.State {
	var failures atomic.Int32
	config := rest.CopyConfig(s.config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripper(func(request *http.Request) (*http.Response, error) {
			reply, err := next.RoundTrip(request)
			if err != nil || !strings.HasSuffix(request.URL.Path, "/configmaps/latency") {
				return reply, err
			}
			body, err := io.ReadAll(reply.Body)
			_ = reply.Body.Close()
			if err != nil || (strings.Contains(string(body), text) && failures.Add(1) <= 2) {
				return nil, errReadFailed
			}
			reply.Body = io.NopCloser(bytes.NewReader(body))
			return reply, nil
		})
	})
	ctx, stop := context.WithCancel(context.Background())
	DeferCleanup(stop)
	watch, err := kube.New(kubernetes.NewForConfigOrDie(config), s.namespace, "latency", "watcher", leaseTimes()).Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(watch).WithOffset(1).To(Receive())
	return watch
}

var errReadFailed = errors.New("the read timed out")

// ProcessOvertakenAtItsNextUpdate is a process whose next update of the
// ConfigMap comes just after another process rewrote it, with the same
// data: the update is made from an old copy. Without it, the API server
// refuses such an update only when two processes happen to race.
func (s *kubeSUT) ProcessOvertakenAtItsNextUpdate() *kube.Store {
	var overtaken atomic.Bool
	config := rest.CopyConfig(s.config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripper(func(request *http.Request) (*http.Response, error) {
			if request.Method == http.MethodPut && strings.HasSuffix(request.URL.Path, "/configmaps/latency") && overtaken.CompareAndSwap(false, true) {
				s.rewriteConfigMap()
			}
			return next.RoundTrip(request)
		})
	})
	return kube.New(kubernetes.NewForConfigOrDie(config), s.namespace, "latency", "overtaken", leaseTimes())
}

// rewriteConfigMap writes the ConfigMap again with the data it holds, as
// another process would: only its resourceVersion changes.
func (s *kubeSUT) rewriteConfigMap() {
	configMap, err := s.client.CoreV1().ConfigMaps(s.namespace).Get(context.Background(), "latency", metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.ReplaceConfigMap(configMap.Data)
}

// ReplaceConfigMap writes the store's ConfigMap with data in one update,
// so its watchers hear of one change.
func (s *kubeSUT) ReplaceConfigMap(data map[string]string) {
	configMaps := s.client.CoreV1().ConfigMaps(s.namespace)
	configMap, err := configMaps.Get(context.Background(), "latency", metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	configMap.Data = data
	_, err = configMaps.Update(context.Background(), configMap, metav1.UpdateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}
