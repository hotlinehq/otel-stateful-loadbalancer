// Package s3 is the S3 store (docs/decisions/store.md, decision 29): the
// state in one JSON file in a bucket, written with conditional writes
// (If-Match on the ETag S3 gives each stored copy, If-None-Match: * for
// the first ring), so a write fails if the state changed since it was
// read; the proposer role in a lease file next to it; and changes found
// by reading the state every second. It works with any service that
// speaks S3's API and honours those conditions, which it checks before
// its first write. The store's rules reach the bucket only through
// Objects, two calls, so a test can put a fake in its place; Service is
// the real one, which speaks plain HTTP with Go's standard library and
// signs each call itself (package sigv4): no AWS SDK.
package s3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

var (
	// ErrUnreadable refuses a state file that does not hold a state:
	// guessing a ring could give a key two owners.
	ErrUnreadable = errors.New("the S3 store's file does not hold a state")
	// ErrNoConditionalWrites refuses a service that wrote over a file
	// when a condition said not to: its every write would be blind, and
	// two proposers could both win.
	ErrNoConditionalWrites = errors.New("the S3 service ignores If-Match or If-None-Match, so the store cannot write safely")
	// ErrTimes refuses times where the holder could not renew the lease
	// before it ends, or a watch that never reads.
	ErrTimes = errors.New("the S3 store needs a retry period above 0 and shorter than the lease's duration, and a read period above 0")
	// ErrPath refuses a state path that is not a JSON file in the bucket,
	// or that is the lease or check file of another ring.
	ErrPath = errors.New("the S3 store's file_path must end in .json but not in .proposer.json or .check.json, not start with /, " +
		"and be at most 1015 bytes")
)

// maxKey is the longest key (a file's path in the bucket) S3 takes.
const maxKey = 1024

// LeaseTimes are how the proposer role is held: how long the lease lasts
// unchanged before another process takes it, and how often the holder
// renews it and others look at it, the same for every store (store
// decision 32). A lost role only slows a ring change: the state's own
// conditional writes, not the lease, keep two proposers from both writing.
type LeaseTimes = store.LeaseTimes

// Store is one process's view of the state in one bucket.
type Store struct {
	objects Objects
	// statePath, leasePath and checkPath are the paths of the state, the
	// lease, and the file the conditional write check uses.
	statePath, leasePath, checkPath string
	lease                           LeaseTimes
	// readEvery is how often a watch reads the state.
	readEvery time.Duration
	// checked is set once the service has shown it honours conditional
	// writes.
	checked atomic.Bool

	// written closes after each write of this process, so its own watches
	// read at once rather than at their next tick.
	lock    sync.Mutex
	written chan struct{}
}

// Objects is what the store needs of a bucket: two calls, each on one
// object by its key (its path in the bucket). Service is the real one.
type Objects interface {
	// Get reads the object at key. When its ETag is still unless, it may
	// leave the body out and give that ETag alone. No object is an Object
	// with an empty ETag, and no error.
	Get(ctx context.Context, key, unless string) (Object, error)
	// Put writes body at key only if the object's ETag is still etag, or,
	// with etag empty, only if there is no object. It gives the new copy's
	// ETag; a condition that failed is store.ErrConflict.
	Put(ctx context.Context, key string, body []byte, etag string) (string, error)
}

// Object is one object as read: its body and the ETag of that copy, a
// tag that changes with each write. The ETag is empty when there is no
// object.
type Object struct {
	Body []byte
	ETag string
}

// New gives the store whose state is at path among objects, reading the
// state every readEvery while watched.
func New(objects Objects, path string, lease LeaseTimes, readEvery time.Duration) (*Store, error) {
	if lease.RetryPeriod <= 0 || lease.RetryPeriod >= lease.Duration || readEvery <= 0 {
		return nil, fmt.Errorf("%w: retry period %s, duration %s, read every %s", ErrTimes, lease.RetryPeriod, lease.Duration, readEvery)
	}
	if err := CheckPath(path); err != nil {
		return nil, err
	}
	name := strings.TrimSuffix(path, ".json")
	return &Store{
		objects: objects, statePath: path, leasePath: name + ".proposer.json", checkPath: name + ".check.json",
		lease: lease, readEvery: readEvery, written: make(chan struct{}),
	}, nil
}

// CheckPath says whether path can hold the state: a JSON file's path, so
// the lease and the check file can sit next to it, and not another ring's
// lease or check file, which that ring would write over.
func CheckPath(path string) error {
	if !strings.HasSuffix(path, ".json") || strings.HasSuffix(path, ".proposer.json") || strings.HasSuffix(path, ".check.json") ||
		strings.HasPrefix(path, "/") || len(path) > maxKey-len(".proposer") {
		return fmt.Errorf("%w: %q", ErrPath, path)
	}
	return nil
}

// Read returns the state as stored now; no file yet is the empty state,
// before the first ring.
func (s *Store) Read(ctx context.Context) (store.State, error) {
	state, _, err := s.read(ctx)
	return state, err
}

// read returns the state and the ETag of the copy it read, empty when
// there is no file.
func (s *Store) read(ctx context.Context) (store.State, string, error) {
	read, err := s.objects.Get(ctx, s.statePath, "")
	if err != nil || read.ETag == "" {
		return store.State{}, "", err
	}
	state, err := parse(read.Body)
	return state, read.ETag, err
}

func parse(body []byte) (store.State, error) {
	state, err := store.ParseState(body)
	if err != nil {
		return store.State{}, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return state, nil
}

// Swap writes to only if the stored Current and Next are still from's:
// it reads the state fresh, checks its versions, and writes with If-Match
// on the ETag of the copy it read, so a write in between fails. Versions
// only go up, so no two writes hold the same body, and an ETag never
// comes back for another state.
func (s *Store) Swap(ctx context.Context, from, to store.State) error {
	body, err := json.Marshal(to)
	if err := errors.Join(store.CheckStep(from, to), err); err != nil {
		return err
	}
	if err := s.checkConditions(ctx); err != nil {
		return err
	}
	stored, etag, err := s.read(ctx)
	if err != nil {
		return err
	}
	if stored.Current != from.Current || stored.Next != from.Next {
		return fmt.Errorf("%w: stored %d/%d, read %d/%d", store.ErrConflict, stored.Current, stored.Next, from.Current, from.Next)
	}
	if _, err = s.objects.Put(ctx, s.statePath, body, etag); err != nil {
		return err
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	close(s.written)
	s.written = make(chan struct{})
	return nil
}

// nextWrite closes after the next write of this process.
func (s *Store) nextWrite() <-chan struct{} {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.written
}

// checkConditions makes sure, once per process, that the service refuses
// a write whose condition fails, using a file of its own: a service that
// ignores the conditions would write over the state blindly. Every write
// it makes has a condition, so a bucket policy that refuses writes with
// none lets it through. The first makes the file if there is none yet.
func (s *Store) checkConditions(ctx context.Context) error {
	if s.checked.Load() {
		return nil
	}
	body := []byte(`{"checks":"conditional writes"}`)
	if _, err := s.objects.Put(ctx, s.checkPath, body, ""); err != nil && !errors.Is(err, store.ErrConflict) {
		return err
	}
	// Once only over a copy that is not there, once only if there is none.
	for _, etag := range []string{`"not-its-etag"`, ""} {
		_, err := s.objects.Put(ctx, s.checkPath, body, etag)
		if err == nil {
			return fmt.Errorf("%w: it wrote over %s with the ETag %q", ErrNoConditionalWrites, s.checkPath, etag)
		}
		if !errors.Is(err, store.ErrConflict) {
			return err
		}
	}
	s.checked.Store(true)
	return nil
}
