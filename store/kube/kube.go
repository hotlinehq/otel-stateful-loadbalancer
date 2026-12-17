// Package kube is the Kubernetes store (docs/decisions/store.md, decision
// 15; exporter decision 12): the state in one ConfigMap, written with
// compare-and-swap on the versions and the ConfigMap's resourceVersion,
// and the proposer role in one Lease, both named after the exporter. The
// store's rules reach the cluster only through Objects, three calls, so a
// test can put a fake in its place; Cluster is the real one. Pods are the
// receivers a service selects.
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

// Name names one of the store's two objects.
type Name int

const (
	// StateObject is the state, in a ConfigMap.
	StateObject Name = iota
	// RoleObject is the proposer role, in a Lease: who holds it.
	RoleObject
)

// Objects is what the store needs of the cluster: its two objects, each
// read and written with its revision, and word of each change of the
// state. Cluster is the real one.
type Objects interface {
	// Get reads the object. No object is an Object with an empty
	// Revision, and no error.
	Get(ctx context.Context, which Name) (Object, error)
	// Put writes body to the object only if its revision is still
	// revision, or, with revision empty, only if there is none. It gives
	// the new revision, which is new at every write, even of the same
	// body; a condition that failed is store.ErrConflict.
	Put(ctx context.Context, which Name, body []byte, revision string) (string, error)
	// Changes sends after the state changes, at least once for any number
	// of changes since it last sent, until ctx ends.
	Changes(ctx context.Context) <-chan struct{}
}

// Object is one object as read: its body and the revision of that copy.
type Object struct {
	Body     []byte
	Revision string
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
	objects Objects
	// identity names this process in the Lease: the sender's pod name.
	identity string
	times    LeaseTimes
}

// New gives the store over objects, as the process identity, holding the
// proposer role with times.
func New(objects Objects, identity string, times LeaseTimes) (*Store, error) {
	if times.RetryPeriod <= 0 || times.RetryPeriod >= times.Duration {
		return nil, fmt.Errorf("%w: retry period %s, duration %s", ErrTimes, times.RetryPeriod, times.Duration)
	}
	return &Store{objects: objects, identity: identity, times: times}, nil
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
	read, err := s.objects.Get(ctx, StateObject)
	if err != nil || read.Revision == "" {
		return store.State{}, "", err
	}
	saved, err := store.ParseState(read.Body)
	if err != nil {
		return store.State{}, "", fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return saved, read.Revision, nil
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
	_, err = s.objects.Put(ctx, StateObject, body, revision)
	return err
}

// Watch sends the state now, then the newest state after each change.
// The channel closes when ctx ends.
func (s *Store) Watch(ctx context.Context) (<-chan store.State, error) {
	changes := s.objects.Changes(ctx)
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
