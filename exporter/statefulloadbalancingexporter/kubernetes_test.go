package statefulloadbalancingexporter_test

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/metadatatest"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube/kubetest"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter with Kubernetes receivers and the Kubernetes store, against
// our fake Kubernetes API server, store/kube/kubetest
// (docs/decisions/exporter.md, decisions 11, 12, 16 and 17): the ring holds pod names, the sender reaches each pod by
// its IP or its DNS name, and the ring lives in a ConfigMap. No kubelet
// runs, so the test gives each pod its IP, on this machine's loopback.
var _ = Describe("The exporter in Kubernetes", Ordered, func() {
	var server *apiServer
	BeforeAll(func() { server = startAPIServer() })

	for _, protocol := range []string{"http", "grpc"} {
		Context("over "+protocol+" with pods r-0 and r-1", func() {
			var sut *kubernetesSUT
			BeforeEach(func() {
				sut = server.forPods(protocol, "r-0", "r-1")
				sut.Start()
			})

			It("writes the first ring of pod names to its ConfigMap, and sends each key to its pod's IP", func() {
				Eventually(sut.Ring).WithTimeout(ringChange).Should(Equal(storedRing{Current: 1, Receivers: []string{"r-0", "r-1"}}))
				sut.Send(letters()...)
				Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf(letters()))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("gives a new pod its keys after the ring change", func() {
				sut.AddPod("r-2")
				Eventually(sut.Ring).WithTimeout(ringChange).Should(Equal(storedRing{Current: 2, Receivers: []string{"r-0", "r-1", "r-2"}}))
				sut.Send(letters()...)
				Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf(letters()))
				Expect(sut.WrongOwners()).To(BeEmpty())
				Expect(sut.Versions()).To(ConsistOf(ring.Version(2)))
			})

			It("takes a deleted pod off the ring once its pod object is gone, though it never answered", func() {
				sut.StopReceiver("r-1")
				sut.DeletePod("r-1")
				Eventually(sut.Ring).WithTimeout(ringChange).Should(Equal(storedRing{Current: 2, Receivers: []string{"r-0"}}))
			})

			It("closes its connection to a pod that left the ring, though the pod still answers", func() {
				Eventually(sut.OpenConnections).WithArguments("r-1").WithTimeout(ringChange).ShouldNot(BeZero())
				sut.DeletePod("r-1")
				Eventually(sut.Ring).WithTimeout(ringChange).Should(Equal(storedRing{Current: 2, Receivers: []string{"r-0"}}))
				if protocol == "grpc" {
					Eventually(sut.OpenConnections).WithArguments("r-1").Should(BeZero())
				}
			})

			It("names each shard's owner by its pod name in the age gauge (decision 33)", func() {
				sut.Send(letters()...)
				Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf(letters()))
				Eventually(sut.AgeServers).Should(HaveLen(64))
				Expect(sut.AgeServers()).To(HaveEach(BeElementOf(owner{Address: "r-0"}, owner{Address: "r-1"})))
			})

			It("keeps a restarted pod's keys, and reaches it at its new IP", func() {
				sut.RestartPodAtNewIP("r-0")
				sut.Send(letters()...)
				Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf(letters()))
				Expect(sut.WrongOwners()).To(BeEmpty())
				Expect(sut.Ring()).To(HaveField("Current", ring.Version(1)))
			})
		})
	}

	Context("with a ring already in its ConfigMap", func() {
		It("keeps a part for a pod with no IP yet", func() {
			sut := server.forPods("http", "r-0")
			sut.AddPodWithoutIP("r-1")
			sut.WriteRing(1, "r-0", "r-1")
			sut.Start()
			sut.Send(letters()...)
			Eventually(sut.Logged).WithTimeout(ringChange).Should(ContainElement(ContainSubstring("no address yet")))
		})

		It("reaches pods by pod.service.namespace with address dns, over TLS unless told it is insecure", func() {
			sut := server.forPods("http", "r-0", "r-1")
			sut.WriteRing(1, "r-0", "r-1")
			sut.StartWith(func(c *statefulloadbalancingexporter.Config) {
				c.Receivers.Kubernetes.Address = "dns"
				tlsOf(c).Insecure = false
			})
			sut.Send(letters()...)
			Eventually(sut.Logged).WithTimeout(ringChange).Should(ContainElement(ContainSubstring("https://r-0.latency." + sut.namespace + ":")))
		})
	})

	Context("with a ring in its ConfigMap edited by hand", func() {
		It("takes a ring with more shards than any sender may run as no ring, and writes its own count over it", func() {
			sut := server.forPods("http", "r-0", "r-1")
			sut.Start()
			sut.EditShardsByHand(store.MaxShards + 1)
			Eventually(sut.Ring).WithTimeout(ringChange).Should(HaveField("Current", ring.Version(3)))
			sut.Send(letters()...)
			Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf(letters()))
		})

		It("keeps sending every shard after the shard count went down and back up while it runs (decision 32)", func() {
			sut := server.forPods("http", "r-0", "r-1")
			sut.Start()
			sut.Send(letters()...)
			Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf(letters()))
			sut.EditShardsByHand(32)
			// The proposer writes its own count back as the next ring.
			Eventually(sut.Ring).WithTimeout(ringChange).Should(HaveField("Current", ring.Version(3)))
			sut.Send(letters()...)
			Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf(slices.Concat(letters(), letters())))
		})

		It("sends nothing to a name that is not one pod name, as whoever edits the ConfigMap must not choose the host", func() {
			sut := server.forPods("http", "r-0")
			sut.WriteRing(1, "r-0", "elsewhere.example#")
			sut.StartWith(func(c *statefulloadbalancingexporter.Config) { c.Receivers.Kubernetes.Address = "dns" })
			sut.Send(letters()...)
			Eventually(sut.Logged).WithTimeout(ringChange).Should(ContainElement(ContainSubstring("not a pod name")))
		})

		It("keeps a part for a static address it cannot use, rather than stop", func() {
			sut := server.forPods("http", "r-0")
			sut.WriteRing(1, sut.URLOf("r-0"), ":")
			sut.StartWith(func(c *statefulloadbalancingexporter.Config) {
				c.Receivers.Kubernetes = nil
				c.Receivers.Static = []string{sut.URLOf("r-0")}
			})
			sut.Send(letters()...)
			Eventually(sut.Logged).WithTimeout(ringChange).Should(ContainElement(ContainSubstring("an address the protocol cannot use")))
		})
	})

	Context("with any store, as service discovery, not the store, says which receivers are gone (Peter, 2026-12-10, Q31)", func() {
		It("takes a deleted pod off the ring with the in_memory store", func() {
			sut := server.forPods("http", "r-0", "r-1")
			sut.StartWith(func(c *statefulloadbalancingexporter.Config) {
				c.Store.Kubernetes = nil
				c.Store.InMemory = &statefulloadbalancingexporter.InMemoryConfig{}
			})
			sut.StopReceiver("r-1")
			sut.DeletePod("r-1")
			Eventually(sut.Ring).WithTimeout(ringChange).Should(Equal(storedRing{Current: 2, Receivers: []string{"r-0"}}))
		})

		It("never takes a static receiver for gone with the Kubernetes store, though no pod has its name", func() {
			sut := server.forPods("http", "r-0", "r-1")
			sut.WriteRing(1, sut.URLOf("r-0"), sut.URLOf("r-1"))
			sut.StopReceiver("r-1")
			sut.StartWith(func(c *statefulloadbalancingexporter.Config) {
				c.Receivers.Kubernetes = nil
				c.Receivers.Static = []string{sut.URLOf("r-0")}
			})
			Consistently(sut.Ring).WithTimeout(5 * time.Second).Should(HaveField("Current", ring.Version(1)))
		})
	})

	Context("with the sender's own namespace", func() {
		It("keeps its ring and finds its receivers in the namespace it runs in when none is set", func() {
			sut := server.forPods("http", "r-0", "r-1")
			server.useNamespace(sut.namespace)
			sut.StartWith(func(c *statefulloadbalancingexporter.Config) {
				c.Store.Kubernetes.Namespace = ""
				c.Receivers.Kubernetes.Service = "latency"
			})
			Expect(sut.Ring()).To(HaveField("Current", ring.Version(1)))
		})
	})

	Context("starting", func() {
		It("refuses to start without a Kubernetes API server to talk to", func() {
			sut := server.forPods("http")
			server.useNoKubeconfig()
			Expect(sut.TryStart()).NotTo(Succeed())
		})

		It("refuses to start when its kubeconfig's certificate cannot be read", func() {
			sut := server.forPods("http")
			server.useBrokenCertificate()
			Expect(sut.TryStart()).NotTo(Succeed())
		})

		It("refuses to start when the receivers' service does not exist", func() {
			sut := server.forPods("http")
			Expect(sut.TryStartWith(func(c *statefulloadbalancingexporter.Config) {
				c.Receivers.Kubernetes.Service = "missing." + sut.namespace
			})).NotTo(Succeed())
		})

		It("refuses to start when it cannot reach the API server for its ring", func() {
			sut := server.forPods("http")
			server.useUnreachableServer()
			Expect(sut.TryStartWith(func(c *statefulloadbalancingexporter.Config) {
				c.Receivers.Kubernetes = nil
				c.Receivers.Static = []string{"http://127.0.0.1:1"}
			})).NotTo(Succeed())
		})

		It("refuses an exporter name that cannot name a ConfigMap and a Lease", func() {
			sut := server.forPods("http")
			sut.name = "Latency"
			Expect(sut.TryStart()).To(MatchError(statefulloadbalancingexporter.ErrStoreName))
		})
	})
})

// apiServer is a fake Kubernetes API server (store/kube/kubetest), and a
// kubeconfig file the exporter reads through KUBECONFIG, as it would
// outside a cluster.
type apiServer struct {
	config     *rest.Config
	folder     string
	namespaces int
}

func startAPIServer() *apiServer {
	server := kubetest.Start()
	DeferCleanup(server.Close)
	return &apiServer{config: server.Config(), folder: GinkgoT().TempDir()}
}

// useKubeconfig points KUBECONFIG at a file reaching host in namespace,
// with a client certificate when one is given, until the test ends.
func (a *apiServer) useKubeconfig(host, namespace string, certificate []byte) {
	file := clientcmdapi.NewConfig()
	file.Clusters["test"] = &clientcmdapi.Cluster{Server: host, CertificateAuthorityData: a.config.CAData}
	user := &clientcmdapi.AuthInfo{}
	if certificate != nil {
		user.ClientCertificateData, user.ClientKeyData = certificate, []byte("not a key")
	}
	file.AuthInfos["test"] = user
	file.Contexts["test"] = &clientcmdapi.Context{Cluster: "test", AuthInfo: "test", Namespace: namespace}
	file.CurrentContext = "test"
	path := filepath.Join(a.folder, fmt.Sprintf("kubeconfig-%d", a.namespaces))
	Expect(clientcmd.WriteToFile(*file, path)).WithOffset(2).To(Succeed())
	GinkgoT().Setenv("KUBECONFIG", path)
}

func (a *apiServer) useNamespace(namespace string) {
	a.useKubeconfig(a.config.Host, namespace, nil)
}

func (a *apiServer) useUnreachableServer() {
	a.useKubeconfig("http://127.0.0.1:1", "default", nil)
}

func (a *apiServer) useBrokenCertificate() {
	a.useKubeconfig(a.config.Host, "default", []byte("not a certificate"))
}

func (a *apiServer) useNoKubeconfig() {
	GinkgoT().Setenv("KUBECONFIG", filepath.Join(a.folder, "none"))
	GinkgoT().Setenv("HOME", a.folder)
}

// kubernetesSUT is a namespace with the service latency and its pods,
// each with a receiver behind the real guard on its own loopback IP and
// one shared port, and the traces exporter in front of them.
type kubernetesSUT struct {
	server    *apiServer
	client    kubernetes.Interface
	namespace string
	protocol  string
	port      int
	// name is the exporter's name in the config, "" for none.
	name string
	// nextIP is the last byte of the next pod IP, 127.0.0.<nextIP>.
	nextIP int

	logCore *observer.ObservedLogs
	logger  *zap.Logger

	lock   sync.Mutex
	traces exporter.Traces
	// ageReader reads the age gauge of the exporter last started.
	ageReader *ageReader
	// storage holds the ring when the in_memory store is used.
	storage   *memoryStorage
	receivers map[string]*podReceiver
	delivered []delivery
	keys      map[string][]byte
	rings     map[ring.Version][]string
}

type podReceiver struct {
	guard *receiver.Guard
	stop  func()
	// open counts the connections senders hold open to it.
	open *atomic.Int32
}

func (a *apiServer) forPods(protocol string, pods ...string) *kubernetesSUT {
	a.namespaces++
	client := kubernetes.NewForConfigOrDie(a.config)
	s := &kubernetesSUT{
		server: a, client: client, namespace: fmt.Sprintf("senders-%d", a.namespaces), protocol: protocol,
		nextIP: 2, receivers: map[string]*podReceiver{}, keys: map[string][]byte{}, rings: map[ring.Version][]string{},
	}
	core, logs := observer.New(zap.InfoLevel)
	s.logCore, s.logger = logs, zap.New(core)
	_, err := client.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: s.namespace}}, metav1.CreateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	_, err = client.CoreV1().Services(s.namespace).Create(context.Background(), &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "latency"},
		Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": "receiver"}, Ports: []corev1.ServicePort{{Port: 4318}}},
	}, metav1.CreateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.port = freePort()
	a.useNamespace("default")
	for _, pod := range pods {
		s.AddPod(pod)
	}
	return s
}

// freePort finds a port free on the loopback IPs the pods use.
func freePort() int {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.2:0")
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	port := listener.Addr().(*net.TCPAddr).Port
	Expect(listener.Close()).WithOffset(2).To(Succeed())
	return port
}

// Start starts the traces exporter with Kubernetes receivers, reached by
// IP without TLS, and the Kubernetes store, both in the test's namespace.
func (s *kubernetesSUT) Start() { s.StartWith(func(*statefulloadbalancingexporter.Config) {}) }

// StartWith starts with settings changed by tune, and waits until a ring
// is in use.
func (s *kubernetesSUT) StartWith(tune func(*statefulloadbalancingexporter.Config)) {
	Expect(s.TryStartWith(tune)).WithOffset(1).To(Succeed())
	Eventually(s.Ring).WithOffset(1).WithTimeout(ringChange).Should(HaveField("Current", Not(BeZero())))
}

func (s *kubernetesSUT) TryStart() error {
	return s.TryStartWith(func(*statefulloadbalancingexporter.Config) {})
}

func (s *kubernetesSUT) TryStartWith(tune func(*statefulloadbalancingexporter.Config)) error {
	factory := statefulloadbalancingexporter.NewFactory()
	config := validConfig(factory)
	overProtocol(config, s.protocol)
	tlsOf(config).Insecure = true
	config.Receivers.Static = nil
	config.Receivers.Kubernetes = &statefulloadbalancingexporter.KubernetesReceiversConfig{}
	Expect(confmap.NewFromStringMap(map[string]any{"service": "latency." + s.namespace, "port": s.port}).
		Unmarshal(config.Receivers.Kubernetes)).WithOffset(2).To(Succeed())
	config.Store.InMemory = nil
	config.Store.Kubernetes = &statefulloadbalancingexporter.KubernetesStoreConfig{Namespace: s.namespace}
	tune(config)
	storage := newMemoryStorage()
	s.lock.Lock()
	if config.Store.InMemory != nil {
		s.storage = storage
	}
	s.lock.Unlock()
	reader := newAgeReader()
	settings := metadatatest.NewSettings(reader.telemetry)
	settings.ID = component.NewIDWithName(factory.Type(), s.name)
	settings.Logger = s.logger
	s.lock.Lock()
	s.ageReader = reader
	s.lock.Unlock()
	traces, err := factory.CreateTraces(context.Background(), settings, config)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	err = traces.Start(context.Background(), hostWith(map[component.ID]component.Component{storageID(): storage}))
	DeferCleanup(traces.Shutdown, context.Background())
	s.lock.Lock()
	s.traces = traces
	s.lock.Unlock()
	return err
}

// AddPod creates a pod the service selects, with a receiver listening on
// a loopback IP of its own.
func (s *kubernetesSUT) AddPod(name string) {
	s.AddPodWithoutIP(name)
	s.giveIP(name)
}

// AddPodWithoutIP creates a selected pod that has no IP yet.
func (s *kubernetesSUT) AddPodWithoutIP(name string) {
	_, err := s.client.CoreV1().Pods(s.namespace).Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app": "receiver"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "receiver", Image: "receiver"}}},
	}, metav1.CreateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// RestartPodAtNewIP stops a pod's receiver and starts a new one, closed,
// at another IP, as a restarted pod comes back.
func (s *kubernetesSUT) RestartPodAtNewIP(name string) {
	s.StopReceiver(name)
	s.giveIP(name)
}

// giveIP starts a receiver for the pod at the next loopback IP, and sets
// that IP in the pod's status, as the kubelet does.
func (s *kubernetesSUT) giveIP(name string) {
	ip := "127.0.0." + strconv.Itoa(s.nextIP)
	s.nextIP++
	s.startReceiver(name, net.JoinHostPort(ip, strconv.Itoa(s.port)))
	pod, err := s.client.CoreV1().Pods(s.namespace).Get(context.Background(), name, metav1.GetOptions{})
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	pod.Status.PodIP = ip
	_, err = s.client.CoreV1().Pods(s.namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
}

func (s *kubernetesSUT) startReceiver(name, address string) {
	guard, err := receiver.NewGuard(receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)
	Expect(err).WithOffset(3).NotTo(HaveOccurred())
	plain, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", address)
	Expect(err).WithOffset(3).NotTo(HaveOccurred())
	listener := &countingListener{Listener: plain, open: &atomic.Int32{}}
	pod := &podReceiver{guard: guard, open: listener.open}
	if s.protocol == "http" {
		server := &http.Server{ReadHeaderTimeout: 5 * time.Second, Handler: guard.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.receive(name, r.Header.Get(receiver.DefaultVersionHeader), readTraces(r))
		}))}
		go func() { _ = server.Serve(listener) }()
		pod.stop = func() { _ = server.Close() }
	} else {
		server := grpc.NewServer(grpc.UnaryInterceptor(guardInterceptor(func() *receiver.Guard { return guard }, receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)))
		ptraceotlp.RegisterGRPCServer(server, &podTraces{s: s, name: name})
		go func() { _ = server.Serve(listener) }()
		pod.stop = server.Stop
	}
	DeferCleanup(pod.stop)
	s.lock.Lock()
	s.receivers[name] = pod
	s.lock.Unlock()
}

type podTraces struct {
	ptraceotlp.UnimplementedGRPCServer
	s    *kubernetesSUT
	name string
}

func (p *podTraces) Export(ctx context.Context, request ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	if ctx.Value(fenceCall{}) == nil {
		version := ""
		if values := metadata.ValueFromIncomingContext(ctx, receiver.DefaultVersionHeader); len(values) > 0 {
			version = values[0]
		}
		p.s.receive(p.name, version, request.Traces())
	}
	return ptraceotlp.NewExportResponse(), nil
}

func readTraces(r *http.Request) ptrace.Traces {
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		unzipped, err := gzip.NewReader(r.Body)
		Expect(err).NotTo(HaveOccurred())
		body = unzipped
	}
	bytes, err := io.ReadAll(body)
	Expect(err).NotTo(HaveOccurred())
	traces, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(bytes)
	Expect(err).NotTo(HaveOccurred())
	return traces
}

// receive records each span's label, as delivered to the pod.
// receive records what reached a pod's service. A call without the version
// is a probe call, passed through, and records nothing.
func (s *kubernetesSUT) receive(pod, versionText string, traces ptrace.Traces) {
	defer GinkgoRecover()
	if versionText == "" {
		return
	}
	version, err := ring.ParseVersion(versionText)
	Expect(err).NotTo(HaveOccurred())
	s.lock.Lock()
	defer s.lock.Unlock()
	for _, resource := range traces.ResourceSpans().All() {
		for _, scope := range resource.ScopeSpans().All() {
			for _, span := range scope.Spans().All() {
				label, _ := span.Attributes().Get("label")
				s.delivered = append(s.delivered, delivery{label: label.Str(), receiver: pod, version: version})
			}
		}
	}
}

// URLOf gives the OTLP over HTTP address of a pod's receiver.
func (s *kubernetesSUT) URLOf(name string) string {
	pod, err := s.client.CoreV1().Pods(s.namespace).Get(context.Background(), name, metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return "http://" + net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(s.port))
}

// OpenConnections counts the connections open to a pod's receiver.
func (s *kubernetesSUT) OpenConnections(name string) int32 {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.receivers[name].open.Load()
}

// countingListener counts the connections it accepted and not yet closed.
type countingListener struct {
	net.Listener
	open *atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.open.Add(1)
	return &countedConn{Conn: conn, open: l.open}, nil
}

type countedConn struct {
	net.Conn
	open   *atomic.Int32
	closed sync.Once
}

func (c *countedConn) Close() error {
	c.closed.Do(func() { c.open.Add(-1) })
	return c.Conn.Close()
}

// StopReceiver stops a pod's receiver: it no longer answers.
func (s *kubernetesSUT) StopReceiver(name string) {
	s.lock.Lock()
	pod := s.receivers[name]
	s.lock.Unlock()
	pod.stop()
}

// DeletePod deletes a pod object at once, as the kubelet does once it
// stopped.
func (s *kubernetesSUT) DeletePod(name string) {
	now := int64(0)
	Expect(s.client.CoreV1().Pods(s.namespace).Delete(context.Background(), name, metav1.DeleteOptions{GracePeriodSeconds: &now})).To(Succeed())
}

// ringChange is how long a ring change, or opening a receiver, may take in
// these tests: the proposer notices a new, deleted or restarted pod at its
// next round, 2 seconds apart, and then needs a round or two more.
const ringChange = 10 * time.Second

// storedRing is the ring the ConfigMap holds.
type storedRing struct {
	Current   ring.Version `json:"current"`
	Receivers []string     `json:"receivers"`
}

// Ring is the ring in use, as the store holds it: the ConfigMap, or the
// storage of the in_memory store.
func (s *kubernetesSUT) Ring() storedRing {
	var stored storedRing
	s.lock.Lock()
	storage := s.storage
	s.lock.Unlock()
	var value []byte
	if storage != nil {
		value = storage.ring()
	} else if configMap, err := s.client.CoreV1().ConfigMaps(s.namespace).Get(context.Background(), s.storeName(), metav1.GetOptions{}); err == nil {
		value = []byte(configMap.Data["state"])
	}
	if len(value) == 0 {
		return stored
	}
	Expect(json.Unmarshal(value, &stored)).To(Succeed())
	s.lock.Lock()
	s.rings[stored.Current] = stored.Receivers
	s.lock.Unlock()
	return stored
}

func (s *kubernetesSUT) storeName() string {
	if s.name == "" {
		return "stateful-loadbalancing"
	}
	return "stateful-loadbalancing-" + s.name
}

// WriteRing writes ring v of receivers to the store's ConfigMap before
// the exporter starts, as an earlier sender would have.
func (s *kubernetesSUT) WriteRing(v ring.Version, receivers ...string) {
	// With the exporter's default shard count, as its proposer writes it.
	value, err := json.Marshal(map[string]any{"current": v, "receivers": receivers, "shards": 64})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	_, err = s.client.CoreV1().ConfigMaps(s.namespace).Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: s.storeName()}, Data: map[string]string{"state": string(value)},
	}, metav1.CreateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.rings[v] = receivers
}

// EditShardsByHand writes the next ring version with another shard count
// and the same receivers, as someone editing the ConfigMap would.
func (s *kubernetesSUT) EditShardsByHand(shards int) {
	configMaps := s.client.CoreV1().ConfigMaps(s.namespace)
	configMap, err := configMaps.Get(context.Background(), s.storeName(), metav1.GetOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	var state map[string]any
	Expect(json.Unmarshal([]byte(configMap.Data["state"]), &state)).WithOffset(1).To(Succeed())
	state["current"] = state["current"].(float64) + 1
	state["shards"] = shards
	value, err := json.Marshal(state)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	configMap.Data["state"] = string(value)
	_, err = configMaps.Update(context.Background(), configMap, metav1.UpdateOptions{})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// Send sends one span per value, routed by route, labelled by value.
func (s *kubernetesSUT) Send(values ...string) {
	traces := ptrace.NewTraces()
	spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	s.lock.Lock()
	for _, value := range values {
		span := spans.AppendEmpty()
		span.Attributes().PutStr("route", value)
		span.Attributes().PutStr("label", value)
		s.keys[value] = []byte("route=" + value + "|")
	}
	running := s.traces
	s.lock.Unlock()
	Expect(running.ConsumeTraces(context.Background(), traces)).WithOffset(1).To(Succeed())
}

func (s *kubernetesSUT) Delivered() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	labels := make([]string, 0, len(s.delivered))
	for _, d := range s.delivered {
		labels = append(labels, d.label)
	}
	return labels
}

func (s *kubernetesSUT) Versions() []ring.Version {
	s.lock.Lock()
	defer s.lock.Unlock()
	var versions []ring.Version
	for _, d := range s.delivered {
		if !slices.Contains(versions, d.version) {
			versions = append(versions, d.version)
		}
	}
	return versions
}

// WrongOwners lists every span that reached a pod other than the owner
// the ring of its version picks.
func (s *kubernetesSUT) WrongOwners() []string {
	s.Ring()
	s.lock.Lock()
	defer s.lock.Unlock()
	var wrong []string
	for _, d := range s.delivered {
		owners, err := ring.New(s.rings[d.version])
		// The exporter's default shard count, 64.
		if err != nil || owners.ShardOwner(ring.Shard(s.keys[d.label], 64)) != d.receiver {
			wrong = append(wrong, d.label)
		}
	}
	return wrong
}

// Logged lists what the exporter logged, with each entry's fields.
func (s *kubernetesSUT) Logged() []string {
	var lines []string
	for _, entry := range s.logCore.All() {
		parts := []string{entry.Message}
		for _, field := range entry.Context {
			if err, ok := field.Interface.(error); ok {
				parts = append(parts, err.Error())
			}
		}
		lines = append(lines, strings.Join(parts, " "))
	}
	return lines
}

// AgeServers are the owners the age gauge names, one per shard.
func (s *kubernetesSUT) AgeServers() []owner {
	s.lock.Lock()
	reader := s.ageReader
	s.lock.Unlock()
	return reader.servers("traces")
}
