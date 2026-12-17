package kubetest

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
)

// Objects is the Kubernetes store's two objects in memory: kube.Objects,
// with no API server in between. Like the API server, it gives every
// write a new revision, counting up across both objects, and refuses a
// write made from an old copy.
type Objects struct {
	lock     sync.Mutex
	revision int
	objects  map[kube.Name]kube.Object
	// watchers are the channels of Changes, each told of every change of
	// the state.
	watchers map[chan struct{}]struct{}
}

// NewObjects gives a store with neither object yet.
func NewObjects() *Objects {
	return &Objects{objects: map[kube.Name]kube.Object{}, watchers: map[chan struct{}]struct{}{}}
}

// Get reads the object.
func (o *Objects) Get(_ context.Context, which kube.Name) (kube.Object, error) {
	o.lock.Lock()
	defer o.lock.Unlock()
	return o.objects[which], nil
}

// Put writes the object only if its revision is still revision, or, with
// revision empty, only if there is none.
func (o *Objects) Put(_ context.Context, which kube.Name, body []byte, revision string) (string, error) {
	o.lock.Lock()
	defer o.lock.Unlock()
	if o.objects[which].Revision != revision {
		return "", fmt.Errorf("%w: object %d is at revision %q, not %q", store.ErrConflict, which, o.objects[which].Revision, revision)
	}
	o.revision++
	written := kube.Object{Body: body, Revision: strconv.Itoa(o.revision)}
	o.objects[which] = written
	if which == kube.StateObject {
		for watcher := range o.watchers {
			select {
			case watcher <- struct{}{}:
			default:
			}
		}
	}
	return written.Revision, nil
}

// Changes tells of each write of the state until ctx ends.
func (o *Objects) Changes(ctx context.Context) <-chan struct{} {
	changes := make(chan struct{}, 1)
	o.lock.Lock()
	defer o.lock.Unlock()
	o.watchers[changes] = struct{}{}
	context.AfterFunc(ctx, func() {
		o.lock.Lock()
		defer o.lock.Unlock()
		delete(o.watchers, changes)
	})
	return changes
}
