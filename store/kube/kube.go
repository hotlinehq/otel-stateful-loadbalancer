// Package kube is the Kubernetes store (docs/decisions/store.md, decision
// 15; exporter decision 12): the state in one ConfigMap, written with
// compare-and-swap on the versions and the ConfigMap's resourceVersion,
// and the proposer role in one Lease, both named after the exporter. A
// receiver is gone only when its pod object is deleted.
package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// ErrUnreadable refuses a ConfigMap whose state cannot be read: guessing
// a ring could give a key two owners.
var ErrUnreadable = errors.New("the store's ConfigMap does not hold a state")

// stateKey is the ConfigMap's one key: the state as JSON.
const stateKey = "state"

// How the proposer role is held: the Kubernetes defaults for a Lease. A
// lost role only slows a ring change; the store's compare-and-swap, not
// the Lease, keeps two proposers from both writing.
const (
	leaseDuration = 15 * time.Second
	renewDeadline = 10 * time.Second
	retryPeriod   = 2 * time.Second
)

// Store is one process's view of the state in a namespace's ConfigMap,
// and its bid for the proposer role in the Lease of the same name.
type Store struct {
	client    kubernetes.Interface
	namespace string
	name      string
	// identity names this process in the Lease: the sender's pod name.
	identity string
}

// New gives the store named name in namespace, as the process identity.
func New(client kubernetes.Interface, namespace, name, identity string) *Store {
	return &Store{client: client, namespace: namespace, name: name, identity: identity}
}

// stored is the state as the ConfigMap holds it.
type stored struct {
	Current       ring.Version `json:"current"`
	Receivers     []string     `json:"receivers"`
	Next          ring.Version `json:"next"`
	NextReceivers []string     `json:"next_receivers"`
}

// Read returns the state as stored now; no ConfigMap yet is the empty
// state, before the first ring.
func (s *Store) Read(ctx context.Context) (store.State, error) {
	state, _, err := s.read(ctx)
	return state, err
}

// read also gives the ConfigMap, nil when there is none yet.
func (s *Store) read(ctx context.Context) (store.State, *corev1.ConfigMap, error) {
	configMap, err := s.client.CoreV1().ConfigMaps(s.namespace).Get(ctx, s.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return store.State{}, nil, nil
	}
	if err != nil {
		return store.State{}, nil, err
	}
	state, err := parse(configMap)
	return state, configMap, err
}

func parse(configMap *corev1.ConfigMap) (store.State, error) {
	var saved stored
	if err := json.Unmarshal([]byte(configMap.Data[stateKey]), &saved); err != nil {
		return store.State{}, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return store.State(saved), nil
}

// Swap writes to only if the stored Current and Next are still from's,
// and the ConfigMap has not changed since this read: the API server
// refuses an update at an older resourceVersion.
func (s *Store) Swap(ctx context.Context, from, to store.State) error {
	if err := store.CheckStep(from, to); err != nil {
		return err
	}
	now, configMap, err := s.read(ctx)
	if err != nil {
		return err
	}
	if now.Current != from.Current || now.Next != from.Next {
		return store.ErrConflict
	}
	data, err := json.Marshal(stored(to))
	switch {
	case err != nil:
	case configMap == nil:
		configMap = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: s.name, Namespace: s.namespace}}
		configMap.Data = map[string]string{stateKey: string(data)}
		_, err = s.client.CoreV1().ConfigMaps(s.namespace).Create(ctx, configMap, metav1.CreateOptions{})
	default:
		configMap.Data = map[string]string{stateKey: string(data)}
		_, err = s.client.CoreV1().ConfigMaps(s.namespace).Update(ctx, configMap, metav1.UpdateOptions{})
	}
	// Another write came between the read and this one, or someone
	// deleted the ConfigMap: read again and decide again.
	if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || apierrors.IsNotFound(err) {
		return store.ErrConflict
	}
	return err
}

// Watch sends the state now, then the newest state after each change.
// The channel closes when ctx ends.
func (s *Store) Watch(ctx context.Context) (<-chan store.State, error) {
	watch := make(chan store.State, 1)
	send := func(state store.State) {
		select {
		case <-watch:
		default:
		}
		watch <- state
	}
	changes := make(chan struct{}, 1)
	changed := func(any) {
		select {
		case changes <- struct{}{}:
		default:
		}
	}
	_, informer := cache.NewInformerWithOptions(cache.InformerOptions{
		ListerWatcher: cache.NewListWatchFromClient(s.client.CoreV1().RESTClient(), "configmaps", s.namespace,
			fields.OneTermEqualSelector("metadata.name", s.name)),
		ObjectType: &corev1.ConfigMap{},
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc:    changed,
			UpdateFunc: func(_, after any) { changed(after) },
			DeleteFunc: changed,
		},
	})
	state, err := s.Read(ctx)
	if err != nil {
		return nil, err
	}
	send(state)
	// uncaught: client-go's informer catches and logs a panic in its own
	// work; a panic here would stop the sender, which no catcher can make
	// safe.
	go informer.RunWithContext(ctx)
	// uncaught: it only reads the store and sends what it read.
	go func() {
		defer close(watch)
		last := state
		for {
			select {
			case <-ctx.Done():
				return
			case <-changes:
			}
			// Each change is read fresh, so the newest state is sent even if
			// changes came faster than they were read.
			state, err := s.Read(ctx)
			if err != nil || equal(state, last) {
				continue
			}
			last = state
			send(state)
		}
	}()
	return watch, nil
}

func equal(a, b store.State) bool {
	return a.Current == b.Current && a.Next == b.Next &&
		slices.Equal(a.Receivers, b.Receivers) && slices.Equal(a.NextReceivers, b.NextReceivers)
}

// Gone returns those of receivers whose pod object is deleted. A pod that
// is only not ready is not gone: it may still accept a request.
func (s *Store) Gone(ctx context.Context, receivers []string) ([]string, error) {
	var gone []string
	for _, receiver := range receivers {
		_, err := s.client.CoreV1().Pods(s.namespace).Get(ctx, receiver, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			gone = append(gone, receiver)
			continue
		}
		if err != nil {
			return nil, err
		}
	}
	return gone, nil
}

// BecomeProposer waits until this process holds the Lease. The context it
// returns ends when the Lease is lost or ctx ends; ending ctx gives the
// Lease up at once.
func (s *Store) BecomeProposer(ctx context.Context) (context.Context, error) {
	held := make(chan context.Context, 1)
	run, stop := context.WithCancel(ctx)
	lost, lose := context.WithCancel(context.Background())
	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Name: s.name, Namespace: s.namespace},
			Client:     s.client.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{Identity: s.identity},
		},
		LeaseDuration:   leaseDuration,
		RenewDeadline:   renewDeadline,
		RetryPeriod:     retryPeriod,
		ReleaseOnCancel: true,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { held <- lost },
			OnStoppedLeading: lose,
		},
	})
	if err != nil {
		stop()
		lose()
		return nil, err
	}
	// uncaught: client-go's leader election catches and logs a panic in
	// its own work; a panic here would stop the sender, which no catcher
	// can make safe.
	go func() {
		defer stop()
		defer lose()
		elector.Run(run)
	}()
	select {
	case role := <-held:
		return role, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
