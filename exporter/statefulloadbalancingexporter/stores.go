package statefulloadbalancingexporter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// The proposer role's default times, in both stores: the Kubernetes
// defaults for a Lease. The role lasts roleDuration without a renewal; a
// Kubernetes holder keeps trying to renew for roleRenewDeadline; every
// process tries every roleRetryPeriod. A lost role only slows a ring
// change.
const (
	roleDuration      = 15 * time.Second
	roleRenewDeadline = 10 * time.Second
	roleRetryPeriod   = 2 * time.Second
)

// ErrStoreName refuses an exporter whose name cannot name a ConfigMap and
// a Lease.
var ErrStoreName = errors.New("store.kubernetes: the exporter's name, with _ and / as -, must be a Kubernetes name")

// ringStore is what the exporter needs of a store: the proposer's calls,
// the role, and the watch the senders follow.
type ringStore interface {
	Read(ctx context.Context) (store.State, error)
	Watch(ctx context.Context) (<-chan store.State, error)
	Swap(ctx context.Context, from, to store.State) error
	BecomeProposer(ctx context.Context) (context.Context, error)
}

// The keys the in_memory store keeps on disk: the whole state now, and
// the version alone, as an older build kept it (decisions 12 and 18).
const (
	stateKey   = "state"
	versionKey = "version"
)

// diskStore is the in-memory store with every write kept on disk first,
// so a restarted sender knows the ring its queue was routed with
// (decision 18).
type diskStore struct {
	*store.Memory

	disk storage.Client
	lock sync.Mutex
}

// openDiskStore starts from the state kept on disk. A version kept alone
// by an older build starts as a ring of that version with no receivers,
// so the first ring proposed is above it, and above every floor it set.
func openDiskStore(ctx context.Context, disk storage.Client) (*diskStore, error) {
	start, err := readState(ctx, disk)
	if err != nil {
		return nil, err
	}
	if start.Current == math.MaxUint64 || start.Next == math.MaxUint64 {
		// The next would go back to 0, which every receiver refuses.
		return nil, fmt.Errorf("%w: %d is the largest", ErrStoredVersion, uint64(math.MaxUint64))
	}
	return &diskStore{Memory: store.NewMemory(start), disk: disk}, nil
}

func readState(ctx context.Context, disk storage.Client) (store.State, error) {
	value, err := disk.Get(ctx, stateKey)
	if err != nil {
		return store.State{}, err
	}
	if len(value) > 0 {
		var kept store.State
		if err := json.Unmarshal(value, &kept); err != nil {
			return store.State{}, fmt.Errorf("%w: %w", ErrStoredVersion, err)
		}
		return kept, nil
	}
	value, err = disk.Get(ctx, versionKey)
	if err != nil || len(value) == 0 {
		return store.State{}, err
	}
	version, err := ring.ParseVersion(string(value))
	if err != nil {
		return store.State{}, fmt.Errorf("%w: %w", ErrStoredVersion, err)
	}
	return store.State{Current: version}, nil
}

// Swap writes the new state to disk, then to memory. Only this sender's
// proposer writes, with steps it built from the state it read, so memory
// takes what the disk took; the lock keeps two writes in order.
func (d *diskStore) Swap(ctx context.Context, from, to store.State) error {
	d.lock.Lock()
	defer d.lock.Unlock()
	value, err := json.Marshal(to)
	if err == nil {
		err = d.disk.Set(ctx, stateKey, value)
	}
	if err != nil {
		return err
	}
	return d.Memory.Swap(ctx, from, to)
}

// kubernetesClient connects to the Kubernetes API server: with the
// kubeconfig file KUBECONFIG names, or else the pod's own service account.
// It also gives the namespace to use when none is set: the pod's own.
func kubernetesClient() (kubernetes.Interface, string, error) {
	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{})
	config, err := loader.ClientConfig()
	if err != nil {
		return nil, "", err
	}
	// Reading the namespace fails only where reading the config did.
	namespace, _, _ := loader.Namespace()
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, "", err
	}
	return client, namespace, nil
}

// storeName names a store after the exporter, such as
// stateful-loadbalancing-latency for stateful_loadbalancing/latency.
func storeName(id component.ID) string {
	return strings.NewReplacer("_", "-", "/", "-").Replace(id.String())
}

// kubernetesStore is the ConfigMap and the Lease named after the exporter.
// This sender bids for the role as its pod name, its host name.
func kubernetesStore(client kubernetes.Interface, id component.ID, namespace string) (*kube.Store, error) {
	name := storeName(id)
	if problems := validation.IsDNS1123Subdomain(name); len(problems) > 0 {
		return nil, fmt.Errorf("%w: %s: %s", ErrStoreName, name, strings.Join(problems, "; "))
	}
	// A host name that cannot be read leaves the name empty, and the Lease
	// refuses a bid without one: this sender then never proposes.
	identity, _ := os.Hostname()
	return kube.New(client, namespace, name, identity, kube.LeaseTimes{
		Duration: roleDuration, RenewDeadline: roleRenewDeadline, RetryPeriod: roleRetryPeriod,
	}), nil
}

// redisClient connects to the Redis server the config names. It dials on
// first use, so a server that does not answer fails the store's first call.
func redisClient(ctx context.Context, config *RedisStoreConfig) (*goredis.Client, error) {
	tlsConfig, err := config.TLS.LoadTLSConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("store.redis.tls: %w", err)
	}
	return goredis.NewClient(&goredis.Options{
		Addr:      config.Endpoint,
		Username:  config.Username,
		Password:  string(config.Password),
		TLSConfig: tlsConfig,
	}), nil
}
