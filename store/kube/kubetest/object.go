package kubetest

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

// Object is one of the Kubernetes store's objects in memory, a
// kube.WatchedObject with no API server in between. Like the API server,
// it gives every write a new revision and refuses a write made from an
// old copy.
type Object struct {
	lock     sync.Mutex
	body     []byte
	revision int
	// watchers are the channels of Changes, each told of every write.
	watchers map[chan struct{}]struct{}
}

// NewObject gives an object that does not exist yet.
func NewObject() *Object {
	return &Object{watchers: map[chan struct{}]struct{}{}}
}

// Get reads the object; no object yet is an empty revision.
func (o *Object) Get(context.Context) (body []byte, revision string, err error) {
	o.lock.Lock()
	defer o.lock.Unlock()
	return o.body, o.revisionText(), nil
}

// Put writes the object only if its revision is still revision, or, with
// revision empty, only if there is none.
func (o *Object) Put(_ context.Context, body []byte, revision string) (string, error) {
	o.lock.Lock()
	defer o.lock.Unlock()
	if o.revisionText() != revision {
		return "", fmt.Errorf("%w: the object is at revision %q, not %q", store.ErrConflict, o.revisionText(), revision)
	}
	o.revision++
	o.body = body
	for watcher := range o.watchers {
		select {
		case watcher <- struct{}{}:
		default:
		}
	}
	return o.revisionText(), nil
}

// revisionText is the revision as the API server writes it, empty before
// the first write.
func (o *Object) revisionText() string {
	if o.revision == 0 {
		return ""
	}
	return strconv.Itoa(o.revision)
}

// Changes tells of each write until ctx ends.
func (o *Object) Changes(ctx context.Context) <-chan struct{} {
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
