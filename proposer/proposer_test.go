package proposer_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/proposer"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The proposer of docs/spec.md, "Changing the ring", with the in-memory
// store and receivers behind the real guard. Each round is one probe call
// every 2 seconds (store decision 13), on a clock the test owns.
var _ = Describe("The proposer", func() {
	var sut *proposerSUT

	Context("with no ring yet", func() {
		BeforeEach(func() { sut = forNoRing("r-0", "r-1") })

		It("writes the first ring once every wanted receiver answers, and opens each at it", func() {
			sut.WaitUntilRing(1)
			Expect(sut.Receivers()).To(Equal([]string{"r-0", "r-1"}))
			Expect(sut.Accepts("r-0", 1)).To(BeTrue())
			Expect(sut.Accepts("r-1", 1)).To(BeTrue())
		})

		It("writes its shard count with the first ring", func() {
			sut.WaitUntilRing(1)
			Expect(sut.Stored().Shards).To(Equal(64))
		})

		It("waits for the first ring while a wanted receiver does not answer", func() {
			sut.Stop("r-1")
			sut.Wait(30 * time.Second)
			Expect(sut.Stored()).To(Equal(store.State{}))
		})

		It("keeps no ring while no receiver is wanted", func() {
			sut.Want()
			sut.Wait(10 * time.Second)
			Expect(sut.Stored()).To(Equal(store.State{}))
		})

		It("refuses to propose a ring with one name twice", func() {
			sut.Want("r-0", "r-0")
			sut.Wait(2 * time.Second)
			Expect(sut.LastError()).To(MatchError(ring.ErrDuplicateReceiver))
		})
	})

	Context("with ring 8 of r-0, r-1 and r-2", func() {
		BeforeEach(func() { sut = forRing(8, "r-0", "r-1", "r-2") })

		It("changes the shard count for the same receivers as a ring change, fenced like any other", func() {
			sut.WantShards(128)
			sut.WaitUntilRing(9)
			Expect(sut.Stored().Shards).To(Equal(128))
			Expect(sut.Receivers()).To(Equal([]string{"r-0", "r-1", "r-2"}))
			Expect(sut.Accepts("r-0", 8)).To(BeFalse())
		})

		It("opens every receiver at 8 and keeps the ring while the wanted receivers stay", func() {
			sut.Wait(10 * time.Second)
			Expect(sut.Accepts("r-0", 8)).To(BeTrue())
			Expect(sut.Accepts("r-2", 8)).To(BeTrue())
			Expect(sut.Accepts("r-1", 7)).To(BeFalse())
			Expect(sut.Stored()).To(Equal(store.State{Current: 8, Receivers: []string{"r-0", "r-1", "r-2"}, Shards: 64}))
		})

		It("scales up: proposes 9 once the new receiver answers, and commits once the old ones fenced at 9", func() {
			sut.Want("r-0", "r-1", "r-2", "r-3")
			sut.WaitUntilRing(9)
			Expect(sut.Receivers()).To(Equal([]string{"r-0", "r-1", "r-2", "r-3"}))
			Expect(sut.Accepts("r-3", 9)).To(BeTrue())
			Expect(sut.Accepts("r-0", 8)).To(BeFalse())
			Expect(sut.TwoOwnersSeen()).To(BeEmpty())
		})

		It("says which rounds wrote the store, so the next one can run at once", func() {
			sut.Want("r-0", "r-1", "r-2", "r-3")
			sut.WaitUntilRing(9)
			Expect(sut.Writes()).To(Equal(2))
			sut.Wait(10 * time.Second)
			Expect(sut.Writes()).To(Equal(2))
		})

		It("says it wrote nothing when another proposer wrote first", func() {
			sut.Want("r-0", "r-1", "r-2", "r-3")
			sut.AnotherProposerWritesFirst()
			sut.Wait(2 * time.Second)
			Expect(sut.LastError()).To(MatchError(store.ErrConflict))
			Expect(sut.Writes()).To(BeZero())
		})

		It("waits to scale up while a wanted receiver does not answer, and never opens the new one before it is in a ring", func() {
			sut.Want("r-0", "r-1", "r-2", "r-3")
			sut.Stop("r-0")
			sut.Wait(30 * time.Second)
			Expect(sut.Stored().Next).To(BeZero())
			Expect(sut.Accepts("r-3", 8)).To(BeFalse())
			sut.Start("r-0")
			sut.WaitUntilRing(9)
		})

		It("sends no fence call while no change is pending: a probe call changes no floor", func() {
			sut.Wait(10 * time.Second)
			Expect(sut.FenceCallsTo("r-0")).To(BeZero())
			Expect(sut.Accepts("r-0", 8)).To(BeTrue())
		})

		It("fences only the receivers of the ring in use while a change is pending", func() {
			sut.Want("r-0", "r-1", "r-2", "r-3")
			sut.WaitUntilRing(9)
			Expect(sut.FenceCallsTo("r-0")).To(Equal(1))
			Expect(sut.FenceCallsTo("r-3")).To(BeZero())
		})

		It("opens a restarted receiver whose guard names its start token only to a fence call, as guards before probe calls do", func() {
			sut.Wait(4 * time.Second)
			sut.RestartWithOldGuard("r-0")
			sut.Wait(4 * time.Second)
			Expect(sut.Accepts("r-0", 8)).To(BeTrue())
			Expect(sut.Accepts("r-0", 7)).To(BeFalse())
		})

		It("scales down once the removed receiver fenced at the new version", func() {
			sut.Want("r-0", "r-1")
			sut.WaitUntilRing(9)
			Expect(sut.Receivers()).To(Equal([]string{"r-0", "r-1"}))
			Expect(sut.Accepts("r-2", 8)).To(BeFalse())
			Expect(sut.TwoOwnersSeen()).To(BeEmpty())
		})

		It("stops calling a receiver once it left the ring", func() {
			sut.Want("r-0", "r-1")
			sut.WaitUntilRing(9)
			sut.ForgetCalls()
			sut.Wait(10 * time.Second)
			Expect(sut.CallsTo("r-2")).To(BeZero())
			Expect(sut.CallsTo("r-1")).To(Equal(5))
		})

		It("waits to commit while an old receiver neither answers nor is gone, and commits once its pod is gone", func() {
			sut.Wait(4 * time.Second)
			sut.Stop("r-2")
			sut.Want("r-0", "r-1")
			sut.WaitUntilPending(9)
			sut.Wait(30 * time.Second)
			Expect(sut.Stored().Current).To(Equal(ring.Version(8)))
			sut.Delete("r-2")
			sut.WaitUntilRing(9)
			Expect(sut.TwoOwnersSeen()).To(BeEmpty())
		})

		It("opens a receiver restarted mid-change at the next version", func() {
			sut.Wait(4 * time.Second)
			sut.Stop("r-0")
			sut.Want("r-1", "r-2", "r-3")
			sut.WaitUntilPending(9)
			sut.Restart("r-1")
			sut.Start("r-0")
			sut.WaitUntilRing(9)
			Expect(sut.Accepts("r-1", 8)).To(BeFalse())
			Expect(sut.Accepts("r-1", 9)).To(BeTrue())
			Expect(sut.TwoOwnersSeen()).To(BeEmpty())
		})

		It("lets a new proposer finish a change the last one started", func() {
			sut.Wait(4 * time.Second)
			sut.Stop("r-0")
			sut.Want("r-1", "r-2", "r-3")
			sut.WaitUntilPending(9)
			sut.ReplaceProposer()
			sut.Start("r-0")
			sut.WaitUntilRing(9)
			Expect(sut.TwoOwnersSeen()).To(BeEmpty())
		})

		It("calls a receiver silent for 9 seconds less often, and every 2 seconds again once it answers", func() {
			sut.Stop("r-2")
			sut.Wait(60 * time.Second)
			Expect(sut.CallsTo("r-2")).To(BeNumerically("<", 12))
			sut.Start("r-2")
			sut.Wait(30 * time.Second)
			sut.ForgetCalls()
			sut.Wait(10 * time.Second)
			Expect(sut.CallsTo("r-2")).To(Equal(5))
		})

		It("starts again from a fresh read after the store could not be read", func() {
			sut.BreakStoreAfterReads(0)
			sut.Wait(2 * time.Second)
			Expect(sut.LastError()).To(MatchError(errStoreDown))
			sut.RepairStore()
			sut.Want("r-0", "r-1", "r-2", "r-3")
			sut.WaitUntilRing(9)
		})

		It("opens no receiver when the read after its start token fails", func() {
			sut.BreakStoreAfterReads(1)
			sut.Wait(2 * time.Second)
			Expect(sut.LastError()).To(MatchError(errStoreDown))
			Expect(sut.Accepts("r-0", 8)).To(BeFalse())
		})

		It("does not commit when it cannot learn which receivers are gone", func() {
			sut.Wait(4 * time.Second)
			sut.Stop("r-2")
			sut.Want("r-0", "r-1")
			sut.WaitUntilPending(9)
			sut.BreakGoneCheck()
			sut.Delete("r-2")
			sut.Wait(2 * time.Second)
			Expect(sut.LastError()).To(MatchError(errGoneUnknown))
			Expect(sut.Stored().Current).To(Equal(ring.Version(8)))
		})
	})
})

var errStoreDown = errors.New("the store is down")

// proposerSUT runs one proposer, round by round, on an in-memory store and
// on receivers behind the real guard. After each round it checks the rule
// that matters most: once a commit moves the ring on, no receiver of the
// old ring still accepts the old version.
type proposerSUT struct {
	memory    *store.Memory
	store     *breakableStore
	receivers *fakeReceivers
	proposer  *proposer.Proposer
	now       time.Time
	lastErr   error
	// seen is the ring in use after the last round.
	seen      store.State
	twoOwners []string
	// writes counts the rounds that said they wrote the store.
	writes int
	// wantedShards is the proposer's shard count; 0 for the default, 64.
	wantedShards int
}

func forNoRing(wanted ...string) *proposerSUT {
	return forState(store.State{}, wanted)
}

func forRing(v ring.Version, receivers ...string) *proposerSUT {
	return forState(store.State{Current: v, Receivers: receivers, Shards: 64}, receivers)
}

func forState(start store.State, wanted []string) *proposerSUT {
	memory := store.NewMemory(start)
	s := &proposerSUT{
		memory:    memory,
		store:     &breakableStore{Memory: memory, readsLeft: -1},
		receivers: &fakeReceivers{guards: map[string]*receiver.Guard{}, stopped: map[string]bool{}, old: map[string]bool{}, calls: map[string]int{}, fenceCalls: map[string]int{}, deleted: map[string]bool{}},
		now:       time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
		seen:      start,
	}
	for _, name := range wanted {
		s.receivers.start(name)
	}
	s.receivers.want(wanted)
	s.proposer = proposer.New(s.store, s.receivers, s.shards())
	return s
}

// Want sets the wanted receivers, starting any that never ran.
func (s *proposerSUT) Want(names ...string) {
	for _, name := range names {
		if !s.receivers.known(name) {
			s.receivers.start(name)
		}
	}
	s.receivers.want(names)
}

// Stop makes a receiver stop answering; Start makes it answer again, with
// its floor and token as they were.
func (s *proposerSUT) Stop(name string)  { s.receivers.setStopped(name, true) }
func (s *proposerSUT) Start(name string) { s.receivers.setStopped(name, false) }

// Restart replaces a receiver by a new one of the same name: closed, floor
// 0, a new start token.
func (s *proposerSUT) Restart(name string) { s.receivers.start(name) }

// RestartWithOldGuard restarts a receiver behind a guard from before probe
// calls, which names its start token only in its own answers, so a probe
// call, passed through to the service, learns neither floor nor token.
func (s *proposerSUT) RestartWithOldGuard(name string) {
	s.receivers.start(name)
	s.receivers.setOld(name)
}

// Delete deletes a receiver's pod: it is gone for good.
func (s *proposerSUT) Delete(name string) { s.receivers.delete(name) }

// ReplaceProposer starts a new proposer that knows nothing, as when the
// role moves to another sender.
func (s *proposerSUT) ReplaceProposer() { s.proposer = proposer.New(s.store, s.receivers, s.shards()) }

// WantShards replaces the proposer by one configured with another shard
// count, as a sender restarted with a new setting.
func (s *proposerSUT) WantShards(shards int) {
	s.wantedShards = shards
	s.ReplaceProposer()
}

func (s *proposerSUT) shards() int {
	if s.wantedShards == 0 {
		return 64
	}
	return s.wantedShards
}

// Wait runs a round every 2 seconds for d.
func (s *proposerSUT) Wait(d time.Duration) {
	for range d / proposer.Interval {
		s.round()
	}
}

// WaitUntilRing runs rounds until ring v is in use, for at most 2 minutes.
func (s *proposerSUT) WaitUntilRing(v ring.Version) {
	s.waitUntil(func(state store.State) bool { return state.Current == v && state.Next == 0 }, "ring %d in use", v)
}

// WaitUntilPending runs rounds until a change to v is pending.
func (s *proposerSUT) WaitUntilPending(v ring.Version) {
	s.waitUntil(func(state store.State) bool { return state.Next == v }, "a change to %d pending", v)
}

func (s *proposerSUT) waitUntil(done func(store.State) bool, what string, v ring.Version) {
	for range 60 {
		if done(s.Stored()) {
			return
		}
		s.round()
	}
	Fail(fmt.Sprintf("no "+what+" after 2 minutes; last round's error: %v", v, s.lastErr))
}

func (s *proposerSUT) round() {
	s.now = s.now.Add(proposer.Interval)
	wrote, err := s.proposer.Round(context.Background(), s.now)
	s.lastErr = err
	if wrote {
		s.writes++
	}
	s.checkOneOwner()
}

// checkOneOwner notes every receiver of the old ring that still accepts
// the old version after a commit.
func (s *proposerSUT) checkOneOwner() {
	now := s.Stored()
	if now.Current != s.seen.Current && s.seen.Current != 0 {
		for _, name := range s.seen.Receivers {
			if s.receivers.accepts(name, s.seen.Current) {
				s.twoOwners = append(s.twoOwners, name)
			}
		}
	}
	s.seen = now
}

// Stored is what the store holds.
func (s *proposerSUT) Stored() store.State {
	state, err := s.memory.Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return state
}

func (s *proposerSUT) Receivers() []string { return s.Stored().Receivers }

// Accepts says whether a receiver lets a data request at v through.
func (s *proposerSUT) Accepts(name string, v ring.Version) bool { return s.receivers.accepts(name, v) }

func (s *proposerSUT) TwoOwnersSeen() []string { return s.twoOwners }

// Writes counts the rounds that said they wrote the store.
func (s *proposerSUT) Writes() int             { return s.writes }
func (s *proposerSUT) LastError() error        { return s.lastErr }
func (s *proposerSUT) CallsTo(name string) int { return s.receivers.callsTo(name) }

// FenceCallsTo counts the fence calls without a start token to a receiver:
// those that only raise its floor.
func (s *proposerSUT) FenceCallsTo(name string) int { return s.receivers.fenceCallsTo(name) }
func (s *proposerSUT) ForgetCalls()                 { s.receivers.forgetCalls() }

// AnotherProposerWritesFirst makes the next write lose to another
// proposer, which proposes r-0 alone in between.
func (s *proposerSUT) AnotherProposerWritesFirst() { s.store.setRace(true) }

// BreakStoreAfterReads lets n reads through, then fails every read.
func (s *proposerSUT) BreakStoreAfterReads(n int) { s.store.setReadsLeft(n) }
func (s *proposerSUT) RepairStore()               { s.store.setReadsLeft(-1) }

// BreakGoneCheck makes asking which receivers are gone fail.
func (s *proposerSUT) BreakGoneCheck() { s.receivers.breakGone() }

// breakableStore is the in-memory store with reads failing on demand.
type breakableStore struct {
	*store.Memory

	lock sync.Mutex
	// readsLeft is how many reads still work; -1 for all of them.
	readsLeft int
	// race makes the next Swap lose to another proposer's write.
	race bool
}

func (b *breakableStore) Swap(ctx context.Context, from, to store.State) error {
	b.lock.Lock()
	race := b.race
	b.race = false
	b.lock.Unlock()
	if race {
		other, err := store.Propose(from, []string{"r-0"}, 64)
		Expect(err).NotTo(HaveOccurred())
		Expect(b.Memory.Swap(ctx, from, other)).To(Succeed())
	}
	return b.Memory.Swap(ctx, from, to)
}

func (b *breakableStore) setRace(race bool) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.race = race
}

func (b *breakableStore) Read(ctx context.Context) (store.State, error) {
	b.lock.Lock()
	if b.readsLeft == 0 {
		b.lock.Unlock()
		return store.State{}, errStoreDown
	}
	if b.readsLeft > 0 {
		b.readsLeft--
	}
	b.lock.Unlock()
	return b.Memory.Read(ctx)
}

func (b *breakableStore) setReadsLeft(n int) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.readsLeft = n
}

// fakeReceivers answers probe and fence calls as receivers do over the
// wire, through the real guard.
type fakeReceivers struct {
	lock    sync.Mutex
	wanted  []string
	guards  map[string]*receiver.Guard
	stopped map[string]bool
	// old are the receivers behind a guard from before probe calls.
	old   map[string]bool
	calls map[string]int
	// fenceCalls counts the fence calls without a start token.
	fenceCalls map[string]int
	// deleted are the receivers whose pod is deleted.
	deleted    map[string]bool
	goneBroken bool
}

var (
	errNoAnswer    = errors.New("no answer")
	errGoneUnknown = errors.New("cannot tell which receivers are gone")
)

func (f *fakeReceivers) Wanted() []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	return slices.Clone(f.wanted)
}

// Probe passes an empty export to the service, and the guard names its
// floor and, while closed, its start token; an old guard names only its
// floor.
func (f *fakeReceivers) Probe(_ context.Context, name string) (ring.Version, string, error) {
	f.lock.Lock()
	f.calls[name]++
	guard, stopped, old := f.guards[name], f.stopped[name], f.old[name]
	f.lock.Unlock()
	if guard == nil || stopped {
		return 0, "", errNoAnswer
	}
	if old {
		return guard.Floor(), "", nil
	}
	return guard.Floor(), guard.ClosedToken(), nil
}

func (f *fakeReceivers) Fence(_ context.Context, name string, v ring.Version, token string) (bool, string, error) {
	f.lock.Lock()
	f.calls[name]++
	if token == "" {
		f.fenceCalls[name]++
	}
	guard, stopped := f.guards[name], f.stopped[name]
	f.lock.Unlock()
	if guard == nil || stopped {
		return false, "", errNoAnswer
	}
	fenced := guard.Fence(v, token)
	return fenced, guard.ClosedToken(), nil
}

func (f *fakeReceivers) Gone(_ context.Context, names []string) ([]string, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if f.goneBroken {
		return nil, errGoneUnknown
	}
	var gone []string
	for _, name := range names {
		if f.deleted[name] {
			gone = append(gone, name)
		}
	}
	return gone, nil
}

// delete stops a receiver for good, as deleting its pod does.
func (f *fakeReceivers) delete(name string) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.stopped[name] = true
	f.deleted[name] = true
}

func (f *fakeReceivers) breakGone() {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.goneBroken = true
}

func (f *fakeReceivers) start(name string) {
	guard, err := receiver.NewGuard(receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	f.lock.Lock()
	defer f.lock.Unlock()
	f.guards[name] = guard
	delete(f.old, name)
}

func (f *fakeReceivers) setOld(name string) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.old[name] = true
}

func (f *fakeReceivers) known(name string) bool {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.guards[name] != nil
}

func (f *fakeReceivers) want(names []string) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.wanted = slices.Clone(names)
}

func (f *fakeReceivers) setStopped(name string, stopped bool) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.stopped[name] = stopped
}

// accepts lets a data request at v through the receiver's guard, if it
// still runs.
func (f *fakeReceivers) accepts(name string, v ring.Version) bool {
	f.lock.Lock()
	guard, stopped := f.guards[name], f.stopped[name]
	f.lock.Unlock()
	if guard == nil || stopped {
		return false
	}
	done, ok := guard.Admit(v)
	if ok {
		done()
	}
	return ok
}

func (f *fakeReceivers) callsTo(name string) int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.calls[name]
}

func (f *fakeReceivers) fenceCallsTo(name string) int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.fenceCalls[name]
}

func (f *fakeReceivers) forgetCalls() {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.calls = map[string]int{}
}
