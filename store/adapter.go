package store

import (
	"context"
	"errors"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
)

// ErrConflict refuses a Swap because the store changed since the caller
// read it. The caller reads again and decides again.
var ErrConflict = errors.New("the store changed since it was read")

// Adapter talks to one kind of store: in memory for tests, Kubernetes
// first for real use. Every adapter keeps the promises below; the spec's
// safety rests on them (docs/spec.md, "Why it holds").
type Adapter interface {
	// Read returns the state as stored now, never a cached copy: a
	// receiver starts only after a fresh read.
	Read(ctx context.Context) (State, error)
	// Watch sends the state now, then the state after each change. A slow
	// reader gets the newest state, not every one in between. The channel
	// closes when ctx ends.
	Watch(ctx context.Context) (<-chan State, error)
	// Swap writes to, but only if the stored Current and Next are still
	// from's; otherwise it returns ErrConflict. Versions only go up, so
	// they name each stored state. It refuses, with ErrNotAStep, a to that
	// CheckStep refuses, so two writers holding the same versions cannot
	// both pass. Swap writes the ring fields only, never Fenced.
	Swap(ctx context.Context, from, to State) error
	// Fence records that receiver now refuses every version below v. v
	// must be the pending version, Next; anything else is refused with
	// ErrNotPending, so a fence never counts for a later change.
	Fence(ctx context.Context, receiver string, v ring.Version) error
	// Gone returns those of receivers that are really gone: they can never
	// accept a request again (in Kubernetes: the pod object is deleted,
	// not merely not ready).
	Gone(ctx context.Context, receivers []string) ([]string, error)
	// BecomeProposer waits until this process holds the proposer role,
	// the one process that changes the ring. The returned context ends
	// when the role is lost or ctx ends; ending ctx gives the role up.
	BecomeProposer(ctx context.Context) (context.Context, error)
}
