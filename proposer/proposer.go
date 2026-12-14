// Package proposer holds the rules of the one process that changes the
// ring (docs/spec.md, "Changing the ring"): it probes every receiver, opens
// receivers that started closed, proposes a new ring when the wanted
// receivers change, fences the old ring's receivers at the new version, and
// commits once each has fenced or is gone. The caller holds the proposer role
// and calls Round every 2 seconds (docs/decisions/store.md, decision 13).
// It uses only Go's standard library, so another store can reuse it.
package proposer

import (
	"context"
	"errors"
	"hash/crc32"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

// The times of store decision 13, Kafka's broker heartbeat defaults.
const (
	// Interval is how often each receiver gets a probe call: the caller
	// calls Round this often.
	Interval = 2 * time.Second
	// downAfter is how long a receiver can go without an answer before it
	// counts as down and is called less often.
	downAfter = 9 * time.Second
	// longestWait is the longest wait between calls to a down receiver.
	longestWait = 30 * time.Second
)

// Store is what the proposer needs of a store.
type Store interface {
	Read(ctx context.Context) (store.State, error)
	Swap(ctx context.Context, from, to store.State) error
}

// Receivers is what the proposer needs to know of the receivers and to
// say to them.
type Receivers interface {
	// Wanted lists the receivers that should make up the ring.
	Wanted() []string
	// Probe asks a receiver for its floor and, while it is closed, its
	// start token, with a call that changes nothing. floor is 0 when it
	// names none. An error means it did not answer.
	Probe(ctx context.Context, receiver string) (floor ring.Version, startToken string, err error)
	// Fence sends a receiver a fence call at version v, carrying its start
	// token or "". fenced is true when it answered 200; startToken is the
	// token it names while it is closed. An error means it did not answer.
	Fence(ctx context.Context, receiver string, v ring.Version, token string) (fenced bool, startToken string, err error)
	// Gone returns those of receivers that can never accept a request
	// again, such as a deleted pod. Where that cannot be known, none is
	// gone, and the proposer waits until each answers.
	Gone(ctx context.Context, receivers []string) ([]string, error)
}

// Proposer keeps what it learnt from its fence calls. Make a new one each
// time the role is taken: it starts knowing nothing, and reads the rest
// from the store.
type Proposer struct {
	store     Store
	receivers Receivers
	// shards is the shard count this proposer writes with each ring.
	shards int
	health map[string]*health

	lock sync.Mutex
	// fencedAt holds, per receiver, the highest version whose fence call
	// it answered with 200.
	fencedAt map[string]ring.Version
}

// New makes a proposer for a store and its receivers, which writes shards
// as the shard count of each ring it proposes.
func New(s Store, receivers Receivers, shards int) *Proposer {
	return &Proposer{store: s, receivers: receivers, shards: shards, health: map[string]*health{}, fencedAt: map[string]ring.Version{}}
}

// Round does one round at time now: it probes every receiver that is due,
// fences those that need it, opens those that are closed, then commits the
// pending change or proposes a new one. wrote says it wrote the store, so the caller can run the next
// round at once rather than wait: a proposal is fenced and committed in
// milliseconds when every receiver answers. An error from the store ends
// the round early; the next round starts again from a fresh read.
func (p *Proposer) Round(ctx context.Context, now time.Time) (wrote bool, err error) {
	state, err := p.store.Read(ctx)
	if err != nil {
		return false, err
	}
	wanted := p.receivers.Wanted()
	closed, unnamed := p.probe(ctx, now, state, wanted)
	maps.Copy(closed, p.fence(ctx, now, state, unnamed))
	if err := p.open(ctx, closed); err != nil {
		return false, err
	}
	if state.Next != 0 {
		return p.commit(ctx, state)
	}
	return p.propose(ctx, now, state, wanted)
}

// probe sends a probe call to every receiver that is due: the members of
// the ring in use and of the pending one, and the wanted ones, so it can
// tell when they are up. It returns the start tokens of those that answered
// closed, and those that answered naming neither a floor nor a token.
func (p *Proposer) probe(ctx context.Context, now time.Time, state store.State, wanted []string) (closed map[string]string, unnamed []string) {
	called := union(members(state), wanted)
	p.forgetAllBut(called, now)
	var due []string
	for _, receiver := range called {
		if p.health[receiver].due(now) {
			due = append(due, receiver)
		}
	}
	answers := make([]probeAnswer, len(due))
	inParallel(due, func(i int, receiver string) {
		floor, startToken, err := p.receivers.Probe(ctx, receiver)
		answers[i] = probeAnswer{floor: floor, startToken: startToken, err: err}
	})
	closed = map[string]string{}
	for i, receiver := range due {
		a := answers[i]
		p.health[receiver].heard(now, a.err == nil)
		switch {
		case a.err != nil:
		case a.startToken != "":
			closed[receiver] = a.startToken
		case a.floor == 0:
			unnamed = append(unnamed, receiver)
		}
	}
	return closed, unnamed
}

// fence sends a fence call at the version the store holds to each receiver
// that needs one, and returns the start tokens of those that answered
// closed. While a change is pending, those are the receivers of the ring in
// use that are due and have not fenced at the pending version. Any time,
// they are the unnamed ones: a guard that names its token only in its own
// answers, as guards did before probe calls, answers a probe naming nothing
// while it is closed, and names its token in the answer to a fence call.
func (p *Proposer) fence(ctx context.Context, now time.Time, state store.State, unnamed []string) map[string]string {
	var called []string
	if state.Next != 0 {
		for _, receiver := range state.Receivers {
			if p.fencedAt[receiver] < state.Next && p.health[receiver].due(now) {
				called = append(called, receiver)
			}
		}
	}
	called = union(called, unnamed)
	v := target(state)
	answers := make([]*answer, len(called))
	inParallel(called, func(i int, receiver string) {
		answers[i] = p.call(ctx, receiver, v, "")
	})
	closed := map[string]string{}
	for i, receiver := range called {
		if answers[i].startToken != "" {
			closed[receiver] = answers[i].startToken
		}
	}
	return closed
}

// inParallel makes call for each receiver at once, and waits for all.
func inParallel(receivers []string, call func(i int, receiver string)) {
	var calls sync.WaitGroup
	for i, receiver := range receivers {
		calls.Add(1)
		// uncaught: call is the caller's send of one request, which the
		// caller runs with no catcher on its own send path too.
		go func() {
			defer calls.Done()
			call(i, receiver)
		}()
	}
	calls.Wait()
}

// open sends each closed receiver that is a member of the ring in use or
// of the pending one a fence call with its start token, at the version of
// a fresh read made after the token arrived. A wanted receiver outside both
// stays closed until it is proposed. The token exists
// only since the receiver started, so the version read after it is never
// older than a commit the receiver missed (store decision 9).
func (p *Proposer) open(ctx context.Context, closed map[string]string) error {
	if len(closed) == 0 {
		return nil
	}
	fresh, err := p.store.Read(ctx)
	if err != nil {
		return err
	}
	members := members(fresh)
	for receiver, token := range closed {
		if slices.Contains(members, receiver) {
			p.call(ctx, receiver, target(fresh), token)
		}
	}
	return nil
}

// commit writes the pending change once every receiver of the ring in use
// has fenced at Next or is gone; until then it waits.
func (p *Proposer) commit(ctx context.Context, state store.State) (bool, error) {
	var waiting []string
	for _, receiver := range state.Receivers {
		if p.fencedAt[receiver] < state.Next {
			waiting = append(waiting, receiver)
		}
	}
	var gone []string
	if len(waiting) > 0 {
		var err error
		if gone, err = p.receivers.Gone(ctx, waiting); err != nil {
			return false, err
		}
	}
	next, err := store.Commit(state, p.fencedAt, gone)
	if errors.Is(err, store.ErrNotAllFenced) {
		return false, nil
	}
	return p.swap(ctx, state, next)
}

// propose writes a change to the wanted receivers or to its shard count
// once each wanted receiver answers. An empty list keeps the ring: no
// receivers is never a ring.
func (p *Proposer) propose(ctx context.Context, now time.Time, state store.State, wanted []string) (bool, error) {
	if len(wanted) == 0 || (sameMembers(wanted, state.Receivers) && state.Shards == p.shards) {
		return false, nil
	}
	for _, receiver := range wanted {
		if !p.health[receiver].up(now) {
			return false, nil
		}
	}
	next, err := store.Propose(state, wanted, p.shards)
	if err != nil {
		return false, err
	}
	return p.swap(ctx, state, next)
}

func (p *Proposer) swap(ctx context.Context, from, to store.State) (bool, error) {
	if err := p.store.Swap(ctx, from, to); err != nil {
		return false, err
	}
	return true, nil
}

// probeAnswer is what one probe call got back.
type probeAnswer struct {
	floor      ring.Version
	startToken string
	err        error
}

// answer is what one fence call got back.
type answer struct {
	startToken string
	err        error
}

// call sends one fence call and keeps a 200 at v.
func (p *Proposer) call(ctx context.Context, receiver string, v ring.Version, token string) *answer {
	fenced, startToken, err := p.receivers.Fence(ctx, receiver, v, token)
	if err == nil && fenced {
		p.lock.Lock()
		p.fencedAt[receiver] = max(p.fencedAt[receiver], v)
		p.lock.Unlock()
	}
	return &answer{startToken: startToken, err: err}
}

// forgetAllBut keeps what is known of these receivers only, and starts the
// count of time for a receiver seen the first time.
func (p *Proposer) forgetAllBut(receivers []string, now time.Time) {
	for receiver := range p.health {
		if !slices.Contains(receivers, receiver) {
			delete(p.health, receiver)
			delete(p.fencedAt, receiver)
		}
	}
	for _, receiver := range receivers {
		if p.health[receiver] == nil {
			p.health[receiver] = &health{since: now, spread: spread(receiver)}
		}
	}
}

// health says when a receiver last answered and when to call it next.
type health struct {
	// since is the last answer, or when the receiver was first seen.
	since    time.Time
	answered bool
	// wait is the wait before the next call to a down receiver; zero while
	// it is up.
	wait    time.Duration
	nextTry time.Time
	// spread, from 0 to 1, takes up to a quarter off each wait, the same
	// part for one receiver each time, so the calls to many receivers that
	// went down together do not all come at once.
	spread float64
}

func (h *health) due(now time.Time) bool { return !now.Before(h.nextTry) }

// up says whether the receiver answered in the last 9 seconds.
func (h *health) up(now time.Time) bool {
	return h.answered && now.Sub(h.since) < downAfter
}

// heard records a call: any answer brings the receiver back to every
// round; after 9 seconds of silence each wait is twice the last, from 4
// up to 30 seconds.
func (h *health) heard(now time.Time, answered bool) {
	if answered {
		h.since, h.answered, h.wait, h.nextTry = now, true, 0, time.Time{}
		return
	}
	if now.Sub(h.since) < downAfter {
		return
	}
	h.wait = min(max(2*h.wait, 2*Interval), longestWait)
	h.nextTry = now.Add(h.wait - time.Duration(h.spread*float64(h.wait)/4))
}

// spread gives each name its own number from 0 to 1.
func spread(name string) float64 {
	return float64(crc32.ChecksumIEEE([]byte(name))) / float64(^uint32(0))
}

// target is the version every fence call carries: the pending one, else
// the one in use, else 1, the first ring's, as a header carries no 0.
func target(s store.State) ring.Version {
	return max(s.Next, s.Current, 1)
}

// members lists the receivers of the ring in use and of the pending one.
func members(s store.State) []string {
	return union(s.Receivers, s.NextReceivers)
}

// union lists every name of a and b once, sorted.
func union(a, b []string) []string {
	return slices.Compact(slices.Sorted(slices.Values(append(slices.Clone(a), b...))))
}

func sameMembers(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}
