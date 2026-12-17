package kube

import (
	"context"
	"fmt"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
)

// stateKey is the ConfigMap's one key: the state as JSON.
const stateKey = "state"

// ConfigMap is the state in a real Kubernetes cluster: the ConfigMap named
// name in namespace, through client.
type ConfigMap struct {
	client    kubernetes.Interface
	namespace string
	name      string
}

// NewConfigMap gives the ConfigMap named name in namespace.
func NewConfigMap(client kubernetes.Interface, namespace, name string) *ConfigMap {
	return &ConfigMap{client: client, namespace: namespace, name: name}
}

// Get reads the ConfigMap's state and its resourceVersion.
func (c *ConfigMap) Get(ctx context.Context) (body []byte, revision string, err error) {
	configMap, err := c.client.CoreV1().ConfigMaps(c.namespace).Get(ctx, c.name, metav1.GetOptions{})
	if err != nil {
		return nil, "", notFoundIsEmpty(err)
	}
	return []byte(configMap.Data[stateKey]), configMap.ResourceVersion, nil
}

// Put writes the ConfigMap's state, created when revision is empty, else
// updated from that copy: the API server refuses an update at an older
// resourceVersion. An update starts from the ConfigMap as stored, so its
// labels, annotations and owners stay.
func (c *ConfigMap) Put(ctx context.Context, body []byte, revision string) (string, error) {
	configMaps := c.client.CoreV1().ConfigMaps(c.namespace)
	data := map[string]string{stateKey: string(body)}
	var written *corev1.ConfigMap
	var err error
	if revision == "" {
		written, err = configMaps.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: c.name, Namespace: c.namespace}, Data: data,
		}, metav1.CreateOptions{})
	} else {
		written, err = configMaps.Get(ctx, c.name, metav1.GetOptions{})
		if err == nil {
			written.ResourceVersion, written.Data = revision, data
			written, err = configMaps.Update(ctx, written, metav1.UpdateOptions{})
		}
	}
	if err != nil {
		return "", conflictOrError(err)
	}
	return written.ResourceVersion, nil
}

// Changes watches the ConfigMap with an informer, which lists it, then
// follows each change.
func (c *ConfigMap) Changes(ctx context.Context) <-chan struct{} {
	changes := make(chan struct{}, 1)
	changed := func(any) {
		select {
		case changes <- struct{}{}:
		default:
		}
	}
	_, informer := cache.NewInformerWithOptions(cache.InformerOptions{
		ListerWatcher: cache.NewListWatchFromClient(c.client.CoreV1().RESTClient(), "configmaps", c.namespace,
			fields.OneTermEqualSelector("metadata.name", c.name)),
		ObjectType: &corev1.ConfigMap{},
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc:    changed,
			UpdateFunc: func(_, after any) { changed(after) },
			DeleteFunc: changed,
		},
	})
	// uncaught: client-go's informer catches and logs a panic in its own
	// work; a panic here would stop the sender, which no catcher can make
	// safe.
	go informer.RunWithContext(ctx)
	return changes
}

// Lease is the proposer role in a real Kubernetes cluster: the Lease named
// name in namespace, through client, which names its holder.
type Lease struct {
	client    kubernetes.Interface
	namespace string
	name      string
	// seconds is how long the Lease lasts unchanged, written into it so
	// that kubectl and other tools see when it runs out.
	seconds int32
}

// NewLease gives the Lease named name in namespace, which lasts seconds
// unchanged.
func NewLease(client kubernetes.Interface, namespace, name string, seconds int32) *Lease {
	return &Lease{client: client, namespace: namespace, name: name, seconds: seconds}
}

// Get reads the name of the Lease's holder and the Lease's
// resourceVersion.
func (l *Lease) Get(ctx context.Context) (body []byte, revision string, err error) {
	lease, err := l.client.CoordinationV1().Leases(l.namespace).Get(ctx, l.name, metav1.GetOptions{})
	if err != nil {
		return nil, "", notFoundIsEmpty(err)
	}
	return []byte(ptr.Deref(lease.Spec.HolderIdentity, "")), lease.ResourceVersion, nil
}

// Put writes the Lease's holder, created when revision is empty, else
// updated from that copy, starting from the Lease as stored so its labels
// and annotations stay. The Lease also gets the time of the write, so
// each write changes it, and with it its resourceVersion.
func (l *Lease) Put(ctx context.Context, body []byte, revision string) (string, error) {
	leases := l.client.CoordinationV1().Leases(l.namespace)
	spec := coordinationv1.LeaseSpec{
		HolderIdentity:       ptr.To(string(body)),
		LeaseDurationSeconds: ptr.To(l.seconds),
		RenewTime:            ptr.To(metav1.NowMicro()),
	}
	var written *coordinationv1.Lease
	var err error
	if revision == "" {
		written, err = leases.Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: l.name, Namespace: l.namespace}, Spec: spec,
		}, metav1.CreateOptions{})
	} else {
		written, err = leases.Get(ctx, l.name, metav1.GetOptions{})
		if err == nil {
			written.ResourceVersion, written.Spec = revision, spec
			written, err = leases.Update(ctx, written, metav1.UpdateOptions{})
		}
	}
	if err != nil {
		return "", conflictOrError(err)
	}
	return written.ResourceVersion, nil
}

// notFoundIsEmpty is no error for an object that does not exist yet.
func notFoundIsEmpty(err error) error {
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// conflictOrError is store.ErrConflict when another write came between
// the read and this one, or someone deleted the object: read again and
// decide again.
func conflictOrError(err error) error {
	if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || apierrors.IsNotFound(err) {
		return fmt.Errorf("%w: %w", store.ErrConflict, err)
	}
	return err
}
