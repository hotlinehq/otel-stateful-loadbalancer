// Package kube is the Kubernetes store (docs/decisions/store.md, decision
// 15; exporter decision 12): the state in one ConfigMap, written with
// compare-and-swap on the versions and the ConfigMap's resourceVersion,
// and the proposer role in one Lease, both named after the exporter. The
// store's rules reach each object only through Object, two calls, so a
// test can put a fake in its place; ConfigMap and Lease are the real ones.
// Pods are the receivers a service selects.
package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

var (
	// ErrUnreadable refuses a ConfigMap whose state cannot be read:
	// guessing a ring could give a key two owners.
	ErrUnreadable = errors.New("the store's ConfigMap does not hold a state")
	// ErrTimes refuses times where the holder could not renew the Lease
	// before it ends.
	ErrTimes = errors.New("the Kubernetes store needs a retry period above 0 and shorter than the Lease's duration")
	// ErrNoIdentity refuses a bid for the proposer role with no name for
	// this process, as the Lease could not say who holds it.
	ErrNoIdentity = errors.New("the Kubernetes store needs a name for this process to bid for the proposer role")
)

// Object is what the store needs of one object in the cluster: read and
// written with its revision. ConfigMap and Lease are the real ones.
type Object interface {
	// Get reads the object's body and the revision of that copy. No
	// object is an empty revision, and no error.
	Get(ctx context.Context) (body []byte, revision string, err error)
	// Put writes body only if the object's revision is still revision,
	// or, with revision empty, only if there is none. It gives the new
	// revision, which is new at every write, even of the same body; a
	// condition that failed is store.ErrConflict.
	Put(ctx context.Context, body []byte, revision string) (string, error)
}

// WatchedObject is an Object that also tells of its changes: the state,
// which every sender follows.
type WatchedObject interface {
	Object
	// Changes sends after the object changes, at least once for any
	// number of changes since it last sent, until ctx ends.
	Changes(ctx context.Context) <-chan struct{}
}

// LeaseTimes are how the proposer role is held in the Lease: how long it
// lasts unchanged before another process takes it, and how often the
// holder renews it and others look at it. A lost role only slows a ring
// change; the store's compare-and-swap, not the Lease, keeps two
// proposers from both writing.
type LeaseTimes struct {
	Duration    time.Duration
	RetryPeriod time.Duration
}

// readRetry is the pause before a failed read of a change is tried again.
const readRetry = time.Second

// Store is one process's view of the state in a namespace's ConfigMap,
// and its bid for the proposer role in the Lease of the same name.
type Store struct {
	state WatchedObject
	role  Object
	// identity names this process in the Lease: the sender's pod name.
	identity string
	times    LeaseTimes
}

// New gives the store of the state in state and the proposer role in
// role, as the process identity, holding the role with times.
func New(state WatchedObject, role Object, identity string, times LeaseTimes) (*Store, error) {
	if times.RetryPeriod <= 0 || times.RetryPeriod >= times.Duration {
		return nil, fmt.Errorf("%w: retry period %s, duration %s", ErrTimes, times.RetryPeriod, times.Duration)
	}
	return &Store{state: state, role: role, identity: identity, times: times}, nil
}

// Read returns the state as stored now; no ConfigMap yet is the empty
// state, before the first ring.
func (s *Store) Read(ctx context.Context) (store.State, error) {
	state, _, err := s.read(ctx)
	return state, err
}

// read also gives the revision of the copy it read, empty when there is
// none yet.
func (s *Store) read(ctx context.Context) (store.State, string, error) {
	body, revision, err := s.state.Get(ctx)
	if err != nil || revision == "" {
		return store.State{}, "", err
	}
	saved, err := store.ParseState(body)
	if err != nil {
		return store.State{}, "", fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return saved, revision, nil
}

// Swap writes to only if the stored Current and Next are still from's,
// and the ConfigMap has not changed since this read: the API server
// refuses an update at an older resourceVersion.
func (s *Store) Swap(ctx context.Context, from, to store.State) error {
	body, err := json.Marshal(to)
	if err := errors.Join(store.CheckStep(from, to), err); err != nil {
		return err
	}
	now, revision, err := s.read(ctx)
	if err != nil {
		return err
	}
	if now.Current != from.Current || now.Next != from.Next {
		return store.ErrConflict
	}
	_, err = s.state.Put(ctx, body, revision)
	return err
}

// Watch sends the state now, then the newest state after each change.
// The channel closes when ctx ends.
func (s *Store) Watch(ctx context.Context) (<-chan store.State, error) {
	changes := s.state.Changes(ctx)
	state, err := s.Read(ctx)
	if err != nil {
		return nil, err
	}
	watch := make(chan store.State, 1)
	watch <- state
	// uncaught: it only reads the store and sends what it read.
	go func() {
		defer close(watch)
		last := state
		var retry <-chan time.Time
		for {
			select {
			case <-ctx.Done():
				return
			case <-changes:
			case <-retry:
			}
			retry = nil
			// Each change is read fresh, so the newest state is sent even if
			// changes came faster than they were read.
			state, err := s.Read(ctx)
			if err != nil {
				// A change is told only once: without trying again, this
				// sender would keep the old ring, which the receivers refuse
				// once fenced, until the next change.
				retry = time.After(readRetry)
				continue
			}
			if store.Equal(state, last) {
				continue
			}
			last = state
			// Only the newest state waits in the channel.
			select {
			case <-watch:
			default:
			}
			watch <- state
		}
	}()
	return watch, nil
}
