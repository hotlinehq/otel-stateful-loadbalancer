package e2e_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/cucumber/godog"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube/kubetest"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/s3test"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/sigv4"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// storeKind names the store the senders share.
type storeKind string

const (
	folderStore     storeKind = "folder"
	kubernetesStore storeKind = "kubernetes"
	s3Store         storeKind = "s3"
)

// The names the fakes and the senders agree on.
const (
	bucketName = "ring-store"
	keyID      = "e2e-key"
	keySecret  = "e2e-secret"
	ringFile   = "rings/e2e.json"
	namespace  = "e2e"
	// storeName is the ConfigMap and the Lease of the exporter
	// stateful_loadbalancing.
	storeName = "stateful-loadbalancing"
)

func ringSteps(sc *godog.ScenarioContext, sut func() *ringSUT) {
	sc.Step(`^a ring of (\d+) receivers is proposed$`, func(n int) error { return sut().WaitProposed(n) })
	sc.Step(`^the ring is changed to (\d+) receivers$`, func(n int) error { return sut().WaitChanged(n) })
}

// ringSUT is the store the senders share, kept by a fake in this test
// where it needs a service: s3test serves a bucket in memory over HTTP,
// kubetest is an API server. The test reads the ring with the store's own
// code, as a sender would.
type ringSUT struct {
	reader interface {
		Read(ctx context.Context) (store.State, error)
	}
	// config is the exporter's store block; env is what a sender's process
	// also needs, such as a kubeconfig.
	config map[string]any
	env    []string
	close  func()
}

// readerLease is the lease the reader is made with; it never bids.
const readerLease = 15 * time.Second

func forStore(kind storeKind, work string) (*ringSUT, error) {
	switch kind {
	case kubernetesStore:
		return forKubernetes(work)
	case s3Store:
		return forS3()
	case folderStore:
		return forFolder(work)
	}
	return nil, fmt.Errorf("%w, not %q", errStoreKind, kind)
}

func forFolder(work string) (*ringSUT, error) {
	path := filepath.Join(work, "ring")
	if err := os.Mkdir(path, 0o700); err != nil {
		return nil, err
	}
	reader, err := folder.New(path, folder.LeaseTimes{Duration: readerLease, RetryPeriod: time.Second}, time.Second)
	if err != nil {
		return nil, err
	}
	return &ringSUT{reader: reader, config: map[string]any{"folder": map[string]any{"path": path}}, close: func() {}}, nil
}

func forS3() (*ringSUT, error) {
	server := s3test.Start(bucketName, keyID, "")
	where := s3.Bucket{Endpoint: server.URL(), Region: "us-east-1", Name: bucketName, PathStyle: true}
	keys := func(context.Context) (sigv4.Keys, error) { return sigv4.Keys{ID: keyID, Secret: keySecret}, nil }
	service, err := s3.NewService(http.DefaultClient, where, keys)
	if err != nil {
		server.Close()
		return nil, err
	}
	reader, err := s3.New(service, ringFile, s3.LeaseTimes{Duration: readerLease, RetryPeriod: time.Second}, time.Second)
	if err != nil {
		server.Close()
		return nil, err
	}
	config := map[string]any{"s3": map[string]any{
		"bucket": bucketName, "file_path": ringFile, "region": "us-east-1", "endpoint": server.URL(),
		"force_path_style": true, "access_key_id": keyID, "secret_access_key": keySecret,
	}}
	return &ringSUT{reader: reader, config: config, close: server.Close}, nil
}

func forKubernetes(work string) (*ringSUT, error) {
	server := kubetest.Start()
	client, err := kubernetes.NewForConfig(server.Config())
	if err == nil {
		_, err = client.CoreV1().Namespaces().Create(context.Background(),
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{})
	}
	var reader *kube.Store
	if err == nil {
		reader, err = kube.New(kube.NewConfigMap(client, namespace, storeName), kube.NewLease(client, namespace, storeName, int32(readerLease/time.Second)), "e2e-reader",
			kube.LeaseTimes{Duration: readerLease, RetryPeriod: time.Second})
	}
	kubeconfig := filepath.Join(work, "kubeconfig")
	if err == nil {
		err = os.WriteFile(kubeconfig, kubeconfigFor(server), 0o600)
	}
	if err != nil {
		server.Close()
		return nil, err
	}
	return &ringSUT{
		reader: reader, config: map[string]any{"kubernetes": map[string]any{"namespace": namespace}},
		env: []string{"KUBECONFIG=" + kubeconfig}, close: server.Close,
	}, nil
}

// kubeconfigFor is a kubeconfig file that trusts the fake API server's
// certificate. The fake checks no credentials.
func kubeconfigFor(server *kubetest.Server) []byte {
	config := server.Config()
	return fmt.Appendf(nil, `apiVersion: v1
kind: Config
clusters:
  - name: fake
    cluster:
      server: %s
      certificate-authority-data: %s
users:
  - name: fake
    user:
      token: e2e
contexts:
  - name: fake
    context:
      cluster: fake
      user: fake
      namespace: %s
current-context: fake
`, config.Host, base64.StdEncoding.EncodeToString(config.CAData), namespace)
}

// Config is the exporter's store block.
func (s *ringSUT) Config() map[string]any { return s.config }

// Env is what a sender's process needs besides its config.
func (s *ringSUT) Env() []string { return s.env }

// WaitProposed waits until a change to a ring of n receivers is pending.
func (s *ringSUT) WaitProposed(n int) error {
	return s.waitForState(fmt.Sprintf("a ring of %d receivers to be proposed", n), func(state store.State) bool {
		return state.Next != 0 && len(state.NextReceivers) == n
	})
}

// WaitChanged waits until the ring in use has n receivers and no change
// is pending. A proposer that died holds its role until its lease runs
// out, 15 seconds, so this waits longer than that.
func (s *ringSUT) WaitChanged(n int) error {
	return s.waitForState(fmt.Sprintf("the ring to have %d receivers", n), func(state store.State) bool {
		return state.Next == 0 && len(state.Receivers) == n
	})
}

func (s *ringSUT) waitForState(what string, holds func(store.State) bool) error {
	var last store.State
	var lastErr error
	err := waitFor(90*time.Second, what, func() bool {
		last, lastErr = s.reader.Read(context.Background())
		return lastErr == nil && holds(last)
	})
	if err != nil {
		return fmt.Errorf("%w; last read %+v, %w", err, last, lastErr)
	}
	return nil
}

func (s *ringSUT) Close() { s.close() }
