// Package folder is a ring store in a folder of a file system: a local disk
// for senders on one machine, or NFS 4.1 shared by many (store decision 30).
// It needs no locks and no clocks shared between processes. The ring is a
// chain of numbered files (store/folder/chain), the proposer role a second
// chain next to it. It uses only Go's standard library.
package folder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder/chain"
)

var (
	// ErrPath refuses a path that is not an absolute path to a folder.
	ErrPath = errors.New("the path must be absolute and name an existing folder")
	// ErrTimes refuses lease times where the holder could not renew before
	// the lease ends, or a watch that never reads.
	ErrTimes = errors.New("the retry period must be above 0 and below the lease's duration, and a watch must read every so often")
	// ErrUnreadable refuses a stored ring that is not a state.
	ErrUnreadable = errors.New("the stored ring cannot be read")
)

// The chains' names: the ring is ring.1, ring.2, ... and the proposer role
// proposer.1, proposer.2, ... each with its boundary files.
const (
	ringChain     = "ring"
	proposerChain = "proposer"
)

// keep is how far behind the newest file each chain's boundary stays: the
// newest file and the one before it stay, so a read in flight seldom starts
// again.
const keep = 2

// LeaseTimes are how the proposer role is held: how long the lease lasts
// unchanged before another process takes it, and how often the holder
// renews it and others look at it, the same for every store (store
// decision 32). A lost role only slows a ring change: the state's own
// conditional writes, not the lease, keep two proposers from both writing.
type LeaseTimes = store.LeaseTimes

// Store is one process's view of the ring in one folder.
type Store struct {
	ring, role *chain.Chain
	lease      LeaseTimes
	readEvery  time.Duration

	// written closes after each write of this process, so its own watches
	// read at once rather than at their next tick.
	lock    sync.Mutex
	written chan struct{}
}

// New gives the store in the folder at path, reading the ring every
// readEvery while watched.
func New(path string, lease LeaseTimes, readEvery time.Duration) (*Store, error) {
	if err := lease.Check(); err != nil || readEvery <= 0 {
		return nil, fmt.Errorf("%w: retry period %s, duration %s, read every %s", ErrTimes, lease.RetryPeriod, lease.Duration, readEvery)
	}
	if err := CheckPath(path); err != nil {
		return nil, err
	}
	folder := dir{path: path}
	return &Store{
		ring: chain.New(folder, ringChain, keep), role: chain.New(folder, proposerChain, keep),
		lease: lease, readEvery: readEvery, written: make(chan struct{}),
	}, nil
}

// CheckPath says whether path can hold a ring: an absolute path to an
// existing folder.
func CheckPath(path string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("%w: %q", ErrPath, path)
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrPath, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %q is not a folder", ErrPath, path)
	}
	return nil
}

// Read returns the ring as stored now; no file yet is the empty state,
// before the first ring.
func (s *Store) Read(ctx context.Context) (store.State, error) {
	state, _, err := s.read(ctx)
	return state, err
}

// read returns the state and the number of the file it read, 0 when there
// is none.
func (s *Store) read(ctx context.Context) (store.State, uint64, error) {
	n, body, err := s.ring.Read(ctx)
	if err != nil || n == 0 {
		return store.State{}, 0, err
	}
	state, err := store.ParseState(body)
	if err != nil {
		return store.State{}, 0, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return state, n, nil
}

// Swap writes to only if the stored Current and Next are still from's: it
// reads the ring fresh, checks its versions, and writes the next file after
// the one it read, which fails if another write came in between. Then it
// cleans up the files behind it.
func (s *Store) Swap(ctx context.Context, from, to store.State) error {
	body, err := json.Marshal(to)
	if err := errors.Join(store.CheckStep(from, to), err); err != nil {
		return err
	}
	stored, n, err := s.read(ctx)
	if err != nil {
		return err
	}
	if stored.Current != from.Current || stored.Next != from.Next {
		return fmt.Errorf("%w: stored %d/%d, read %d/%d", store.ErrConflict, stored.Current, stored.Next, from.Current, from.Next)
	}
	_, err = s.ring.Append(ctx, n, body)
	if errors.Is(err, chain.ErrConflict) {
		err = fmt.Errorf("%w: %w", store.ErrConflict, err)
	}
	if err != nil {
		return err
	}
	s.lock.Lock()
	close(s.written)
	s.written = make(chan struct{})
	s.lock.Unlock()
	// The write is in; a failed cleanup only leaves old files for the next.
	_ = s.ring.Clean(ctx)
	return nil
}

// nextWrite closes after the next write of this process.
func (s *Store) nextWrite() <-chan struct{} {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.written
}

// Watch sends the state now, then the newest state after each change. A
// folder tells no one of a change (inotify misses other machines' writes
// on NFS), so it reads the ring every readEvery; a write of this same
// process is read at once. The channel closes when ctx ends.
func (s *Store) Watch(ctx context.Context) (<-chan store.State, error) {
	// wrote is taken before each read, so a write of this process made
	// while the watch reads, or before it waits, still wakes it.
	wrote := s.nextWrite()
	state, n, err := s.read(ctx)
	if err != nil {
		return nil, err
	}
	watch := make(chan store.State, 1)
	watch <- state
	// uncaught: it only reads the folder and sends what it read.
	go func() {
		defer close(watch)
		every := time.NewTicker(s.readEvery)
		defer every.Stop()
		last := state
		for {
			select {
			case <-ctx.Done():
				return
			case <-every.C:
			case <-wrote:
			}
			// A failed read, or a ring it cannot read, is tried again at
			// the next tick.
			wrote = s.nextWrite()
			next, read, err := s.read(ctx)
			if err != nil || read == n {
				continue
			}
			n = read
			if store.Equal(next, last) {
				continue
			}
			last = next
			// Only the newest state waits in the channel.
			select {
			case <-watch:
			default:
			}
			watch <- next
		}
	}()
	return watch, nil
}
