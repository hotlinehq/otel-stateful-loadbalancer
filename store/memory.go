package store

import (
	"context"
	"slices"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
)

// Memory is an Adapter that keeps the state in this process, for tests of
// the other parts. Delete stands for a receiver's pod being deleted, and
// Create for a new one of the same name.
type Memory struct {
	lock     sync.Mutex
	state    State
	gone     map[string]bool
	watchers map[chan State]bool
	// proposer holds one token while the role is held.
	proposer chan struct{}
}

var _ Adapter = (*Memory)(nil)

// NewMemory starts the store with a state.
func NewMemory(start State) *Memory {
	return &Memory{
		state:    start.clone(),
		gone:     map[string]bool{},
		watchers: map[chan State]bool{},
		proposer: make(chan struct{}, 1),
	}
}

// Read returns a copy of the stored state.
func (m *Memory) Read(context.Context) (State, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	return m.state.clone(), nil
}

// Watch sends the state now and after each change, newest only.
func (m *Memory) Watch(ctx context.Context) (<-chan State, error) {
	watch := make(chan State, 1)
	m.lock.Lock()
	defer m.lock.Unlock()
	m.watchers[watch] = true
	watch <- m.state.clone()
	context.AfterFunc(ctx, func() {
		m.lock.Lock()
		defer m.lock.Unlock()
		delete(m.watchers, watch)
		close(watch)
	})
	return watch, nil
}

// Swap writes the ring fields of to if Current and Next are still from's.
func (m *Memory) Swap(_ context.Context, from, to State) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	if err := CheckStep(from, to); err != nil {
		return err
	}
	if m.state.Current != from.Current || m.state.Next != from.Next {
		return ErrConflict
	}
	m.state.Current, m.state.Receivers = to.Current, slices.Clone(to.Receivers)
	m.state.Next, m.state.NextReceivers = to.Next, slices.Clone(to.NextReceivers)
	m.changed()
	return nil
}

// Fence records receiver's fence at the pending version v.
func (m *Memory) Fence(_ context.Context, receiver string, v ring.Version) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	if err := checkFence(m.state, v); err != nil {
		return err
	}
	if m.state.Fenced[receiver] == v {
		return nil
	}
	m.state.Fenced[receiver] = v
	m.changed()
	return nil
}

// Delete marks a receiver as gone for good.
func (m *Memory) Delete(receiver string) {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.gone[receiver] = true
}

// Create marks a receiver of that name as present again, as a new pod
// with the same name is.
func (m *Memory) Create(receiver string) {
	m.lock.Lock()
	defer m.lock.Unlock()
	delete(m.gone, receiver)
}

// Gone returns those of receivers that were deleted.
func (m *Memory) Gone(_ context.Context, receivers []string) ([]string, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	var gone []string
	for _, receiver := range receivers {
		if m.gone[receiver] {
			gone = append(gone, receiver)
		}
	}
	return gone, nil
}

// BecomeProposer waits for the role; it is given up when ctx ends.
func (m *Memory) BecomeProposer(ctx context.Context) (context.Context, error) {
	select {
	case m.proposer <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	context.AfterFunc(ctx, func() { <-m.proposer })
	return ctx, nil
}

// changed sends the new state to every watcher, replacing one it has not
// read yet. The caller holds the lock.
func (m *Memory) changed() {
	for watch := range m.watchers {
		select {
		case <-watch:
		default:
		}
		watch <- m.state.clone()
	}
}
