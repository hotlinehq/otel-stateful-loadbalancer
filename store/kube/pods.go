package kube

import (
	"context"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// ErrNoSelector refuses a service that selects no pods by label, such as
// one whose endpoints are set by hand: its receivers cannot be followed.
var ErrNoSelector = errors.New("the receivers' service selects no pods by label")

// Pods are the receivers in Kubernetes: the pods a service selects
// (docs/decisions/exporter.md, decisions 11, 16 and 17). The ring holds
// each pod's name, so a restarted pod keeps its keys. A pod that is only
// not ready stays wanted; one being deleted is no longer wanted, and is
// gone once its pod object is deleted. A finished pod, Failed or
// Succeeded, is neither wanted nor waited for.
type Pods struct {
	client    kubernetes.Interface
	namespace string
	service   string
	// known is the informer's copy of the selected pods, set by Watch.
	known cache.Store
}

// NewPods gives the pods the service selects in namespace.
func NewPods(client kubernetes.Interface, namespace, service string) *Pods {
	return &Pods{client: client, namespace: namespace, service: service, known: cache.NewStore(cache.MetaNamespaceKeyFunc)}
}

// Watch reads the service's selector once, then follows the pods it
// selects until ctx ends. It returns once the first list has arrived.
func (p *Pods) Watch(ctx context.Context) error {
	service, err := p.client.CoreV1().Services(p.namespace).Get(ctx, p.service, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if len(service.Spec.Selector) == 0 {
		return fmt.Errorf("%w: %s", ErrNoSelector, p.service)
	}
	selector := labels.SelectorFromSet(service.Spec.Selector).String()
	// One list first, so a sender that may not list the pods fails at
	// start: the informer would retry forever, and start never return.
	_, err = p.client.CoreV1().Pods(p.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector, Limit: 1})
	if err != nil {
		return err
	}
	known, informer := cache.NewInformerWithOptions(cache.InformerOptions{
		ListerWatcher: cache.NewFilteredListWatchFromClient(p.client.CoreV1().RESTClient(), "pods", p.namespace,
			func(options *metav1.ListOptions) { options.LabelSelector = selector }),
		ObjectType: &corev1.Pod{},
		Handler:    cache.ResourceEventHandlerFuncs{},
	})
	p.known = known
	// uncaught: client-go's informer catches and logs a panic in its own
	// work; a panic here would stop the sender, which no catcher can make
	// safe.
	go informer.RunWithContext(ctx)
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return ctx.Err()
	}
	return nil
}

// Wanted lists, sorted, the names of the selected pods not being deleted
// and not finished.
func (p *Pods) Wanted() []string {
	var names []string
	for _, item := range p.known.List() {
		pod := item.(*corev1.Pod)
		if pod.DeletionTimestamp == nil && !finished(pod) {
			names = append(names, pod.Name)
		}
	}
	slices.Sort(names)
	return names
}

// IP gives a selected pod's IP, or "" before it has one.
func (p *Pods) IP(name string) string {
	item, found, _ := p.known.GetByKey(p.namespace + "/" + name)
	if !found {
		return ""
	}
	return item.(*corev1.Pod).Status.PodIP
}

// Gone returns those of names whose pod object is deleted or finished,
// asking the API server rather than the copy, which may lag behind. A pod
// that is only not ready, or is shutting down, is not gone: it may still
// accept a request.
func (p *Pods) Gone(ctx context.Context, names []string) ([]string, error) {
	var gone []string
	for _, name := range names {
		pod, err := p.client.CoreV1().Pods(p.namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) || (err == nil && finished(pod)) {
			gone = append(gone, name)
			continue
		}
		if err != nil {
			return nil, err
		}
	}
	return gone, nil
}

// finished says a pod's phase is Failed or Succeeded, as for a pod evicted
// from its node: every container has stopped and Kubernetes never starts
// them again, though the pod object stays until someone deletes it.
func finished(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded
}
