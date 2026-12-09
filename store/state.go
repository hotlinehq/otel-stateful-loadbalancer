// Package store holds the one agreed record of the ring (docs/spec.md,
// "Store"): the version in use, the change in progress and which receivers
// have fenced; the rules that change it; and the Adapter interface each
// store implements. It uses only Go's standard library.
package store

import (
	"errors"
	"fmt"
	"slices"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
)

var (
	// ErrChangePending refuses a proposal while another change is under
	// way: one change at a time.
	ErrChangePending = errors.New("a ring change is already pending")
	// ErrSameReceivers refuses a proposal of the list already in use.
	ErrSameReceivers = errors.New("the proposed receivers are the ones in use")
	// ErrNoChange refuses a commit with no change pending.
	ErrNoChange = errors.New("no ring change is pending")
	// ErrNotAllFenced refuses a commit while a receiver of the ring in use
	// has neither fenced at the next version nor gone.
	ErrNotAllFenced = errors.New("not every receiver of the ring in use has fenced")
	// ErrNotAStep refuses a write that is neither a proposal nor a commit.
	ErrNotAStep = errors.New("the new state is neither a proposal nor a commit of the old one")
	// ErrNotPending refuses a fence at any version but the pending one.
	ErrNotPending = errors.New("a fence must be at the pending version")
)

// State is what the store holds. It is a value: the rules below return a
// new State and never change the one they are given.
type State struct {
	// Current is the version of the ring senders use now; 0 before the
	// first ring.
	Current ring.Version
	// Receivers are the receivers of ring Current.
	Receivers []string
	// Next is the version of the ring being changed to; 0 when no change
	// is pending.
	Next ring.Version
	// NextReceivers are the receivers of ring Next.
	NextReceivers []string
	// Fenced holds, per receiver, the highest version it has fenced at:
	// it refuses everything older. Each receiver writes its own entry
	// through its adapter.
	Fenced map[string]ring.Version
}

// Propose starts a change to a new list of receivers: Next becomes
// Current + 1. The proposer writes the result with Adapter.Swap.
func Propose(s State, receivers []string) (State, error) {
	if s.Next != 0 {
		return State{}, fmt.Errorf("%w: version %d", ErrChangePending, s.Next)
	}
	if _, err := ring.New(receivers); err != nil {
		return State{}, err
	}
	if sameMembers(s.Receivers, receivers) {
		return State{}, ErrSameReceivers
	}
	next := s.clone()
	next.Next = s.Current + 1
	next.NextReceivers = slices.Clone(receivers)
	return next, nil
}

// Commit makes the pending change the ring in use. It is refused until
// every receiver of the ring in use has fenced at Next or is in gone: then
// no receiver of the old ring can still accept a key the new ring moved.
// The proposer writes the result with Adapter.Swap.
func Commit(s State, gone []string) (State, error) {
	if s.Next == 0 {
		return State{}, ErrNoChange
	}
	var waiting []string
	for _, receiver := range s.Receivers {
		if s.Fenced[receiver] < s.Next && !slices.Contains(gone, receiver) {
			waiting = append(waiting, receiver)
		}
	}
	if len(waiting) > 0 {
		return State{}, fmt.Errorf("%w at version %d: %v", ErrNotAllFenced, s.Next, waiting)
	}
	next := s.clone()
	next.Current, next.Receivers = s.Next, slices.Clone(s.NextReceivers)
	next.Next, next.NextReceivers = 0, nil
	return next, nil
}

// CheckStep says whether to can follow from: a proposal (Next goes from 0
// to Current + 1) or a commit (Current becomes Next, Next becomes 0). An
// adapter calls it before every Swap, so the versions only go up and each
// pair of versions is written once.
func CheckStep(from, to State) error {
	proposal := from.Next == 0 && to.Current == from.Current && to.Next == from.Current+1
	commit := from.Next != 0 && to.Current == from.Next && to.Next == 0
	if !proposal && !commit {
		return fmt.Errorf("%w: from %d/%d to %d/%d", ErrNotAStep, from.Current, from.Next, to.Current, to.Next)
	}
	return nil
}

// checkFence refuses a fence at any version but the pending one.
func checkFence(s State, v ring.Version) error {
	if s.Next == 0 || v != s.Next {
		return fmt.Errorf("%w: fence at %d, pending %d", ErrNotPending, v, s.Next)
	}
	return nil
}

// clone copies every list and map, so a new State shares nothing with s.
func (s State) clone() State {
	fenced := make(map[string]ring.Version, len(s.Fenced))
	for receiver, v := range s.Fenced {
		fenced[receiver] = v
	}
	return State{
		Current:       s.Current,
		Receivers:     slices.Clone(s.Receivers),
		Next:          s.Next,
		NextReceivers: slices.Clone(s.NextReceivers),
		Fenced:        fenced,
	}
}

func sameMembers(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}
