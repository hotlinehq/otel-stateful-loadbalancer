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

	Context("when a write fails", func() {
		It("gives the API server's error, not a conflict, so the proposer does not read again as if it raced", func() {
			sut := server.forNamespace()
			process := sut.ProcessWhoseWritesFail()
			to, err := store.Propose(store.State{}, []string{"r-0"}, 64)
			Expect(err).NotTo(HaveOccurred())
			err = process.Swap(context.Background(), store.State{}, to)
			Expect(err).To(MatchError(errWriteFailed))
			Expect(err).NotTo(MatchError(store.ErrConflict))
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
			Expect(err).To(MatchError(kube.ErrNoIdentity))
		})
	})

	Context("being made", func() {
		It("refuses times where the holder could not renew the Lease before it ends", func() {
			for _, times := range []kube.LeaseTimes{{Duration: time.Second}, {Duration: time.Second, RetryPeriod: time.Second}} {
				_, err := kube.New(kubetest.NewObject(), kubetest.NewObject(), "first", times)
				Expect(err).To(MatchError(kube.ErrTimes), "%+v", times)
			}
		})
	})

	Context("holding the proposer role", func() {
		It("names its holder in the Lease, where kubectl shows it, and empties it when the role is given up", func() {
			sut := server.forNamespace()
			resign := sut.BecomeProposerUntilResigned(sut.Process("first"))
			Expect(sut.LeaseHolder()).To(Equal("first"))
			resign()
			Eventually(sut.LeaseHolder).Should(BeEmpty())
		})

		It("learns it lost the role when someone deletes the Lease", func() {
			sut := server.forNamespace()
			held := sut.BecomeProposer(sut.Process("first"))
			sut.DeleteLease()
			Eventually(held.Done()).Should(BeClosed())
		})

		It("writes how long the Lease lasts, so kubectl shows when it runs out", func() {
			sut := server.forNamespace()
			sut.BecomeProposerUntilResigned(sut.Process("first"))
			Expect(sut.LeaseDurationSeconds()).To(Equal(int32(1)))
		})
	})

	Context("when the ConfigMap has labels another tool put there", func() {
		It("keeps them when it writes a new state", func() {
			sut := server.forNamespace()
			sut.StartAtRing(1, "r-0")
			sut.LabelConfigMap("app.kubernetes.io/managed-by", "Helm")
			sut.StartAtRing(2, "r-1")
			Expect(sut.ConfigMapLabels()).To(HaveKeyWithValue("app.kubernetes.io/managed-by", "Helm"))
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

// The Kubernetes store's own rules, over its two objects kept in memory
// (kubetest.Object), with no API server: each process reaches them over
// a link of its own that a test can cut.
var _ = Describe("The Kubernetes store, over objects in memory", func() {
	storetest.ItKeepsTheStorePromises(func() storetest.Subject {
		sut := forObjectsInMemory()
		sut.StartAtRing(8, "r-0", "r-1", "r-2")
		return storetest.Subject{Store: sut.Process("first"), SecondProcess: sut.Process("second")}
	})

	Context("holding the proposer role", func() {
		var sut *memorySUT
		BeforeEach(func() { sut = forObjectsInMemory() })

		It("learns it lost the role when another process took the Lease", func() {
			held := sut.BecomeProposer(sut.Process("first"))
			sut.GiveTheLeaseTo("someone-else")
			Eventually(held.Done()).Should(BeClosed())
		})

		It("learns it lost the role when it cannot renew the Lease", func() {
			process := sut.Process("first")
			held := sut.BecomeProposer(process)
			sut.Cut(process)
			Eventually(held.Done()).Should(BeClosed())
		})

		It("has given the Lease up by the time it tells the holder the role ended", func() {
			held, resign := sut.BecomeProposerUntilResigned(sut.Process("first"))
			resign()
			Eventually(held.Done()).Should(BeClosed())
			Expect(sut.LeaseHolder()).To(BeEmpty())
		})

		It("passes the role on once a holder that died stops renewing the Lease, as timed on the taker's own clock", func() {
			first := sut.Process("first")
			sut.BecomeProposer(first)
			sut.Cut(first)
			sut.BecomeProposer(sut.Process("second"))
			Expect(sut.LeaseHolder()).To(Equal("second"))
		})

		It("keeps trying while it cannot reach the objects, and takes the role once it can", func() {
			process := sut.Process("first")
			sut.Cut(process)
			holds := sut.StartBecomingProposer(process)
			Consistently(holds).WithTimeout(3 * testRetryPeriod).ShouldNot(BeClosed())
			sut.Reconnect(process)
			Eventually(holds).Should(BeClosed())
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
	return storeOver(kubernetes.NewForConfigOrDie(s.config), s.namespace, identity)
}

// storeOver is the store named latency in namespace, through client.
func storeOver(client kubernetes.Interface, namespace, identity string) *kube.Store {
	process, err := kube.New(kube.NewConfigMap(client, namespace, "latency"), kube.NewLease(client, namespace, "latency", 1), identity, leaseTimes())
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return process
}

// testRetryPeriod is short, so a test of a lost Lease waits a few
// renewals of 20 milliseconds and a Lease of 300, not of 2 and 15 seconds.
const (
	testRetryPeriod   = 20 * time.Millisecond
	testLeaseDuration = 300 * time.Millisecond
)

func leaseTimes() kube.LeaseTimes {
	return kube.LeaseTimes{Duration: testLeaseDuration, RetryPeriod: testRetryPeriod}
}

// BecomeProposerUntilResigned waits until process holds the role, and
// gives the function that resigns it.
func (s *kubeSUT) BecomeProposerUntilResigned(process *kube.Store) context.CancelFunc {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	_, err := process.BecomeProposer(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return resign
}

// BecomeProposer waits until process holds the role, and gives the
// context that ends when it loses it.
func (s *kubeSUT) BecomeProposer(process *kube.Store) context.Context {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	held, err := process.BecomeProposer(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return held
}

// DeleteLease deletes the store's Lease, as someone cleaning up by hand
// would.
func (s *kubeSUT) DeleteLease() {
	err := s.client.CoordinationV1().Leases(s.namespace).Delete(context.Background(), "latency", metav1.DeleteOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// LeaseHolder is the holder the Lease names, as kubectl shows it.
func (s *kubeSUT) LeaseHolder() string {
	lease, err := s.client.CoordinationV1().Leases(s.namespace).Get(context.Background(), "latency", metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	if lease.Spec.HolderIdentity == nil {
		return ""
	}
	return *lease.Spec.HolderIdentity
}

// StartAtRing writes rings one by one up to version with receivers, as
// a store's history would, so the versions only go up.
func (s *kubeSUT) StartAtRing(version ring.Version, receivers ...string) {
	writeRingsUpTo(s.Process("setup"), version, receivers)
}

func writeRingsUpTo(writer *kube.Store, version ring.Version, receivers []string) {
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
	return storeOver(kubernetes.NewForConfigOrDie(&rest.Config{Host: "http://127.0.0.1:1"}), s.namespace, "unreachable")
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
	watch, err := storeOver(kubernetes.NewForConfigOrDie(config), s.namespace, "watcher").Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(watch).WithOffset(1).To(Receive())
	return watch
}

var (
	errReadFailed  = errors.New("the read timed out")
	errWriteFailed = errors.New("the write timed out")
)

// ProcessWhoseWritesFail is a process whose every create or update times
// out on the way to the API server.
func (s *kubeSUT) ProcessWhoseWritesFail() *kube.Store {
	config := rest.CopyConfig(s.config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripper(func(request *http.Request) (*http.Response, error) {
			if request.Method == http.MethodPost || request.Method == http.MethodPut {
				return nil, errWriteFailed
			}
			return next.RoundTrip(request)
		})
	})
	return storeOver(kubernetes.NewForConfigOrDie(config), s.namespace, "failing")
}

// ProcessOvertakenAtItsNextUpdate is a process whose next update of the
// ConfigMap comes just after another process rewrote it, keeping its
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
	return storeOver(kubernetes.NewForConfigOrDie(config), s.namespace, "overtaken")
}

// rewriteConfigMap writes the ConfigMap again with the data it holds and
// one more label, as another tool would: its resourceVersion changes.
func (s *kubeSUT) rewriteConfigMap() {
	s.LabelConfigMap("rewritten", "yes")
}

// LabelConfigMap puts a label on the store's ConfigMap, as Helm or an
// operator would.
func (s *kubeSUT) LabelConfigMap(name, value string) {
	configMaps := s.client.CoreV1().ConfigMaps(s.namespace)
	configMap, err := configMaps.Get(context.Background(), "latency", metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	configMap.Labels = map[string]string{name: value}
	_, err = configMaps.Update(context.Background(), configMap, metav1.UpdateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// ConfigMapLabels are the labels on the store's ConfigMap.
func (s *kubeSUT) ConfigMapLabels() map[string]string {
	configMap, err := s.client.CoreV1().ConfigMaps(s.namespace).Get(context.Background(), "latency", metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return configMap.Labels
}

// LeaseDurationSeconds is how long the Lease says it lasts, as kubectl
// shows it.
func (s *kubeSUT) LeaseDurationSeconds() int32 {
	lease, err := s.client.CoordinationV1().Leases(s.namespace).Get(context.Background(), "latency", metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(lease.Spec.LeaseDurationSeconds).WithOffset(1).NotTo(BeNil())
	return *lease.Spec.LeaseDurationSeconds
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

type memorySUT struct {
	state *kubetest.Object
	role  *kubetest.Object
	links map[*kube.Store]*atomic.Bool
}

// forObjectsInMemory keeps the store's objects in memory, with no API
// server.
func forObjectsInMemory() *memorySUT {
	return &memorySUT{state: kubetest.NewObject(), role: kubetest.NewObject(), links: map[*kube.Store]*atomic.Bool{}}
}

// Process is one sender's view of the store, over a link of its own.
func (s *memorySUT) Process(identity string) *kube.Store {
	down := &atomic.Bool{}
	process, err := kube.New(&link{object: s.state, down: down}, &link{object: s.role, down: down}, identity, leaseTimes())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.links[process] = down
	return process
}

func (s *memorySUT) StartAtRing(version ring.Version, receivers ...string) {
	writeRingsUpTo(s.Process("setup"), version, receivers)
}

// Cut stops process reaching the objects, as a sender that dies or loses
// its network: it lets go of nothing.
func (s *memorySUT) Cut(process *kube.Store) { s.links[process].Store(true) }

// Reconnect lets process reach the objects again.
func (s *memorySUT) Reconnect(process *kube.Store) { s.links[process].Store(false) }

// GiveTheLeaseTo writes holder into the Lease, as another process taking
// it would.
func (s *memorySUT) GiveTheLeaseTo(holder string) {
	_, revision, err := s.role.Get(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	_, err = s.role.Put(context.Background(), []byte(holder), revision)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// LeaseHolder is the holder the Lease names, empty when it was given up.
func (s *memorySUT) LeaseHolder() string {
	holder, _, err := s.role.Get(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return string(holder)
}

// BecomeProposer waits until process holds the role.
func (s *memorySUT) BecomeProposer(process *kube.Store) context.Context {
	held, _ := s.BecomeProposerUntilResigned(process)
	return held
}

// BecomeProposerUntilResigned waits until process holds the role, and
// gives the function that resigns it.
func (s *memorySUT) BecomeProposerUntilResigned(process *kube.Store) (context.Context, context.CancelFunc) {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	held, err := process.BecomeProposer(ctx)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return held, resign
}

// StartBecomingProposer waits for the role in the background; the channel
// closes once process holds it.
func (s *memorySUT) StartBecomingProposer(process *kube.Store) <-chan struct{} {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	holds := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		if _, err := process.BecomeProposer(ctx); err == nil {
			close(holds)
		}
	}()
	return holds
}

// link is one process's way to one object: it passes every call on until
// down, shared by the process's links, cuts it.
type link struct {
	object *kubetest.Object
	down   *atomic.Bool
}

var errCut = errors.New("the link to the objects is cut")

func (l *link) Get(ctx context.Context) (body []byte, revision string, err error) {
	if l.down.Load() {
		return nil, "", errCut
	}
	return l.object.Get(ctx)
}

func (l *link) Put(ctx context.Context, body []byte, revision string) (string, error) {
	if l.down.Load() {
		return "", errCut
	}
	return l.object.Put(ctx, body, revision)
}

func (l *link) Changes(ctx context.Context) <-chan struct{} { return l.object.Changes(ctx) }
