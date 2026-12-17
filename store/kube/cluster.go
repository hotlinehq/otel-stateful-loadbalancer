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

// Cluster is the store's two objects in a real Kubernetes cluster: the
// ConfigMap and the Lease named name in namespace, through client.
type Cluster struct {
	client    kubernetes.Interface
	namespace string
	name      string
}

// NewCluster gives the store named name in namespace.
func NewCluster(client kubernetes.Interface, namespace, name string) *Cluster {
	return &Cluster{client: client, namespace: namespace, name: name}
}

// Get reads the ConfigMap's state, or the name of the Lease's holder.
func (c *Cluster) Get(ctx context.Context, which Name) (Object, error) {
	if which == RoleObject {
		lease, err := c.client.CoordinationV1().Leases(c.namespace).Get(ctx, c.name, metav1.GetOptions{})
		if err != nil {
			return Object{}, notFoundIsEmpty(err)
		}
		return Object{Body: []byte(ptr.Deref(lease.Spec.HolderIdentity, "")), Revision: lease.ResourceVersion}, nil
	}
	configMap, err := c.client.CoreV1().ConfigMaps(c.namespace).Get(ctx, c.name, metav1.GetOptions{})
	if err != nil {
		return Object{}, notFoundIsEmpty(err)
	}
	return Object{Body: []byte(configMap.Data[stateKey]), Revision: configMap.ResourceVersion}, nil
}

// notFoundIsEmpty is no error for an object that does not exist yet.
func notFoundIsEmpty(err error) error {
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// Put writes the ConfigMap's state, or the Lease's holder, created when
// revision is empty, else updated from that copy: the API server refuses
// an update at an older resourceVersion. The Lease also gets the time of
// the write, so each write changes it, and with it its resourceVersion.
func (c *Cluster) Put(ctx context.Context, which Name, body []byte, revision string) (string, error) {
	meta := metav1.ObjectMeta{Name: c.name, Namespace: c.namespace, ResourceVersion: revision}
	var written metav1.Object
	var err error
	if which == RoleObject {
		leases := c.client.CoordinationV1().Leases(c.namespace)
		lease := &coordinationv1.Lease{ObjectMeta: meta, Spec: coordinationv1.LeaseSpec{
			HolderIdentity: ptr.To(string(body)), RenewTime: ptr.To(metav1.NowMicro()),
		}}
		if revision == "" {
			written, err = leases.Create(ctx, lease, metav1.CreateOptions{})
		} else {
			written, err = leases.Update(ctx, lease, metav1.UpdateOptions{})
		}
	} else {
		configMaps := c.client.CoreV1().ConfigMaps(c.namespace)
		configMap := &corev1.ConfigMap{ObjectMeta: meta, Data: map[string]string{stateKey: string(body)}}
		if revision == "" {
			written, err = configMaps.Create(ctx, configMap, metav1.CreateOptions{})
		} else {
			written, err = configMaps.Update(ctx, configMap, metav1.UpdateOptions{})
		}
	}
	// Another write came between the read and this one, or someone
	// deleted the object: read again and decide again.
	if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || apierrors.IsNotFound(err) {
		return "", fmt.Errorf("%w: %w", store.ErrConflict, err)
	}
	if err != nil {
		return "", err
	}
	return written.GetResourceVersion(), nil
}

// Changes watches the ConfigMap with an informer, which lists it, then
// follows each change.
func (c *Cluster) Changes(ctx context.Context) <-chan struct{} {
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
