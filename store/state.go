// Package store holds the one agreed record of the ring (docs/spec.md,
// "Store"): the version in use and the change in progress; the rules that
// change it; and an in-memory store. Each store keeps the promises tested
// in store/storetest, and each caller declares the store calls it needs.
// Receivers never read or write it: the proposer fences them with fence
// calls and keeps their answers (docs/decisions/store.md, decision 8). It uses only
// Go's standard library.
package store

import (
	"errors"
	"fmt"
	"slices"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
)

// ErrConflict refuses a Swap because the store changed since it was read.
// The caller reads again and decides again.
var ErrConflict = errors.New("the store changed since it was read")

var (
	// ErrChangePending refuses a proposal while another change is under
	// way: one change at a time.
	ErrChangePending = errors.New("a ring change is already pending")
	// ErrSameReceivers refuses a proposal of the list already in use.
	ErrSameReceivers = errors.New("the proposed receivers are the ones in use")
	// ErrNoChange refuses a commit with no change pending.
	ErrNoChange = errors.New("no ring change is pending")
	// ErrNotAllFenced refuses a commit while a receiver of the ring in use
	// has neither answered a fence call at the next version nor gone.
	ErrNotAllFenced = errors.New("not every receiver of the ring in use has fenced")
	// ErrNotAStep refuses a write that is neither a proposal nor a commit.
	ErrNotAStep = errors.New("the new state is neither a proposal nor a commit of the old one")
)

// State is what the store holds. It is a value: the rules below return a
// new State and never change the one they are given. A store that keeps
// it as text keeps it as JSON with these names.
type State struct {
	// Current is the version of the ring senders use now; 0 before the
	// first ring.
	Current ring.Version `json:"current"`
	// Receivers are the receivers of ring Current.
	Receivers []string `json:"receivers"`
	// Next is the version of the ring being changed to; 0 when no change
	// is pending.
	Next ring.Version `json:"next"`
	// NextReceivers are the receivers of ring Next.
	NextReceivers []string `json:"next_receivers"`
}

// Propose starts a change to a new list of receivers: Next becomes
// Current + 1. The proposer writes the result with its store's Swap.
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
	// At the largest version, Next would wrap to 0, which reads as no
	// change: refused, rather than written again and again.
	if err := CheckStep(s, next); err != nil {
		return State{}, err
	}
	return next, nil
}

// Commit makes the pending change the ring in use. fencedAt holds, per
// receiver, the highest version whose fence call it answered, as the
// proposer recorded it. Commit is refused until every receiver of the ring
// in use is fenced at Next or is in gone: then no receiver of the old ring
// can still accept a key the new ring moved. The proposer writes the
// result with its store's Swap.
func Commit(s State, fencedAt map[string]ring.Version, gone []string) (State, error) {
	if s.Next == 0 {
		return State{}, ErrNoChange
	}
	var waiting []string
	for _, receiver := range s.Receivers {
		if fencedAt[receiver] < s.Next && !slices.Contains(gone, receiver) {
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
	proposal := from.Next == 0 && to.Current == from.Current && to.Next == from.Current+1 && to.Next != 0
	commit := from.Next != 0 && to.Current == from.Next && to.Next == 0
	if !proposal && !commit {
		return fmt.Errorf("%w: from %d/%d to %d/%d", ErrNotAStep, from.Current, from.Next, to.Current, to.Next)
	}
	return nil
}

// clone copies every list, so a new State shares nothing with s.
func (s State) clone() State {
	return State{
		Current:       s.Current,
		Receivers:     slices.Clone(s.Receivers),
		Next:          s.Next,
		NextReceivers: slices.Clone(s.NextReceivers),
	}
}

func sameMembers(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}
