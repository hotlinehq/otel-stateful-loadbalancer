package store_test

import (
	"context"
	"fmt"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The in-memory adapter is the store for tests of every other part. It
// must keep the promises every adapter keeps (store.Adapter).
var _ = Describe("The in-memory store", func() {
	var sut *memorySUT
	BeforeEach(func() {
		sut = forMemoryWithRing(8, "r-0", "r-1", "r-2")
		DeferCleanup(sut.Close)
	})

	It("reads what was written", func() {
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		Expect(sut.Read().Next).To(Equal(ring.Version(9)))
	})

	It("lets only one of two proposers win, since both read the same state", func() {
		before := sut.Read()
		Expect(sut.TryProposeFrom(before, "r-0", "r-1", "r-2", "r-3")).To(Succeed())
		Expect(sut.TryProposeFrom(before, "r-0", "r-1")).To(MatchError(store.ErrConflict))
		Expect(sut.Read().NextReceivers).To(Equal([]string{"r-0", "r-1", "r-2", "r-3"}))
	})

	It("lets exactly one of many proposers racing at once win", func() {
		Expect(sut.RaceProposers(20)).To(Equal(1))
	})

	It("lets a fence only go up", func() {
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		sut.Fence("r-0", 9)
		Expect(sut.TryFence("r-0", 8)).To(MatchError(store.ErrNotPending))
		Expect(sut.Read().Fenced).To(HaveKeyWithValue("r-0", ring.Version(9)))
	})

	It("refuses a fence at any version but the pending one, so a fence never counts for a later change", func() {
		Expect(sut.TryFence("r-0", 9)).To(MatchError(store.ErrNotPending))
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		Expect(sut.TryFence("r-0", 12)).To(MatchError(store.ErrNotPending))
		Expect(sut.Read().Fenced).NotTo(HaveKey("r-0"))
	})

	It("refuses a swap that is neither a proposal nor a commit, so two writers cannot both pass", func() {
		before := sut.Read()
		sut.ProposeFrom(before, "r-0", "r-1", "r-2", "r-3")
		pending := sut.Read()
		changed := pending
		changed.NextReceivers = []string{"r-0", "r-1"}
		Expect(sut.TrySwap(pending, changed)).To(MatchError(store.ErrNotAStep))
		backwards := before
		backwards.Current = 7
		Expect(sut.TrySwap(pending, backwards)).To(MatchError(store.ErrNotAStep))
	})

	It("keeps fences when the proposer writes the state, since only receivers write them", func() {
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		sut.Fence("r-0", 9)
		sut.CommitWithFencesDropped(sut.Read(), "r-1", "r-2")
		Expect(sut.Read().Current).To(Equal(ring.Version(9)))
		Expect(sut.Read().Fenced).To(HaveKeyWithValue("r-0", ring.Version(9)))
	})

	It("hands out copies, so a reader cannot change the store", func() {
		read := sut.Read()
		read.Receivers[0] = "changed"
		read.Fenced["r-9"] = 99
		Expect(sut.Read().Receivers).To(Equal([]string{"r-0", "r-1", "r-2"}))
		Expect(sut.Read().Fenced).NotTo(HaveKey("r-9"))
	})

	It("shows a watcher the state now, then each change", func() {
		watch := sut.Watch()
		Eventually(watch).Should(Receive(HaveField("Current", ring.Version(8))))
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		Eventually(watch).Should(Receive(HaveField("Next", ring.Version(9))))
		sut.Fence("r-0", 9)
		Eventually(watch).Should(Receive(HaveField("Fenced", HaveKeyWithValue("r-0", ring.Version(9)))))
	})

	It("shows a slow watcher the newest state, not a backlog", func() {
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		watch := sut.Watch()
		sut.Fence("r-0", 9)
		sut.Fence("r-1", 9)
		sut.Fence("r-2", 9)
		Eventually(watch).Should(Receive(HaveField("Fenced", HaveLen(3))))
		Consistently(watch).ShouldNot(Receive())
	})

	It("tells no watcher about a fence repeated at the same version, since nothing changed", func() {
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		sut.Fence("r-0", 9)
		watch := sut.Watch()
		Eventually(watch).Should(Receive())
		sut.Fence("r-0", 9)
		Consistently(watch).ShouldNot(Receive())
	})

	It("closes a watch when its context ends", func() {
		watch := sut.WatchUntilStopped()
		sut.StopWatching()
		Eventually(watch).Should(BeClosed())
	})

	It("says which receivers are really gone", func() {
		sut.Delete("r-1")
		Expect(sut.Gone("r-0", "r-1", "r-2")).To(Equal([]string{"r-1"}))
	})

	It("no longer counts a receiver as gone once one of its name is created again", func() {
		sut.Delete("r-1")
		sut.Create("r-1")
		Expect(sut.Gone("r-0", "r-1", "r-2")).To(BeEmpty())
	})

	It("gives the proposer role to one process at a time", func() {
		sut.BecomeProposer("first")
		sut.StartBecomingProposer("second")
		Consistently(sut.Proposer).Should(Equal("first"))
		sut.Resign("first")
		Eventually(sut.Proposer).Should(Equal("second"))
	})

	It("tells the holder its role is lost when its context ends", func() {
		held := sut.BecomeProposer("first")
		sut.Resign("first")
		Eventually(held.Done()).Should(BeClosed())
	})

	It("stops waiting for the proposer role when the waiter gives up", func() {
		sut.BecomeProposer("first")
		Expect(sut.GiveUpWaitingForProposer()).To(MatchError(context.Canceled))
	})
})

type memorySUT struct {
	memory    *store.Memory
	stopWatch context.CancelFunc
	lock      sync.Mutex
	proposer  string
	resign    map[string]context.CancelFunc
	// ends are the cancel functions of every context the sut started:
	// Close ends them, so no watch or waiting proposer outlives the test.
	ends []context.CancelFunc
}

func forMemoryWithRing(version ring.Version, receivers ...string) *memorySUT {
	return &memorySUT{
		memory: store.NewMemory(store.State{Current: version, Receivers: receivers}),
		resign: map[string]context.CancelFunc{},
	}
}

func (s *memorySUT) Close() {
	s.lock.Lock()
	defer s.lock.Unlock()
	for _, end := range s.ends {
		end()
	}
}

// background returns a context that Close ends.
func (s *memorySUT) background() (context.Context, context.CancelFunc) {
	ctx, end := context.WithCancel(context.Background())
	s.lock.Lock()
	defer s.lock.Unlock()
	s.ends = append(s.ends, end)
	return ctx, end
}

func (s *memorySUT) Read() store.State {
	state, err := s.memory.Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return state
}

func (s *memorySUT) TryProposeFrom(from store.State, receivers ...string) error {
	to, err := store.Propose(from, receivers)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return s.memory.Swap(context.Background(), from, to)
}

func (s *memorySUT) ProposeFrom(from store.State, receivers ...string) {
	Expect(s.TryProposeFrom(from, receivers...)).WithOffset(1).To(Succeed())
}

// CommitWithFencesDropped commits, then writes a state with no fences at
// all, as a proposer holding a stale copy might.
func (s *memorySUT) CommitWithFencesDropped(from store.State, gone ...string) {
	to, err := store.Commit(from, gone)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	to.Fenced = nil
	Expect(s.memory.Swap(context.Background(), from, to)).WithOffset(1).To(Succeed())
}

// RaceProposers starts n proposers at once, each reading and then
// proposing a list of its own, and counts the winners.
func (s *memorySUT) RaceProposers(n int) int {
	var wins sync.WaitGroup
	var lock sync.Mutex
	won := 0
	start := make(chan struct{})
	for i := range n {
		wins.Go(func() {
			<-start
			defer GinkgoRecover()
			from, err := s.memory.Read(context.Background())
			Expect(err).NotTo(HaveOccurred())
			// A proposer that reads after the winner wrote sees the change
			// pending and stops there; that is a loss too.
			to, err := store.Propose(from, []string{"r-0", "r-1", "r-2", fmt.Sprintf("x-%d", i)})
			if err == nil && s.memory.Swap(context.Background(), from, to) == nil {
				lock.Lock()
				won++
				lock.Unlock()
			}
		})
	}
	close(start)
	wins.Wait()
	return won
}

func (s *memorySUT) TryFence(receiver string, v ring.Version) error {
	return s.memory.Fence(context.Background(), receiver, v)
}

func (s *memorySUT) Fence(receiver string, v ring.Version) {
	Expect(s.TryFence(receiver, v)).WithOffset(1).To(Succeed())
}

func (s *memorySUT) TrySwap(from, to store.State) error {
	return s.memory.Swap(context.Background(), from, to)
}

func (s *memorySUT) Create(receiver string) { s.memory.Create(receiver) }

func (s *memorySUT) Watch() <-chan store.State {
	ctx, _ := s.background()
	watch, err := s.memory.Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return watch
}

func (s *memorySUT) WatchUntilStopped() <-chan store.State {
	ctx, stop := s.background()
	s.stopWatch = stop
	watch, err := s.memory.Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return watch
}

func (s *memorySUT) StopWatching() { s.stopWatch() }

func (s *memorySUT) Delete(receiver string) { s.memory.Delete(receiver) }

func (s *memorySUT) Gone(receivers ...string) []string {
	gone, err := s.memory.Gone(context.Background(), receivers)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return gone
}

// BecomeProposer waits until name holds the proposer role.
func (s *memorySUT) BecomeProposer(name string) context.Context {
	ctx, resign := s.background()
	held, err := s.memory.BecomeProposer(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.hold(name, resign)
	return held
}

// StartBecomingProposer waits for the role in the background.
func (s *memorySUT) StartBecomingProposer(name string) {
	ctx, resign := s.background()
	go func() {
		defer GinkgoRecover()
		if _, err := s.memory.BecomeProposer(ctx); err == nil {
			s.hold(name, resign)
		}
	}()
}

func (s *memorySUT) GiveUpWaitingForProposer() error {
	ctx, giveUp := s.background()
	giveUp()
	_, err := s.memory.BecomeProposer(ctx)
	return err
}

func (s *memorySUT) hold(name string, resign context.CancelFunc) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.proposer = name
	s.resign[name] = resign
}

func (s *memorySUT) Resign(name string) {
	s.lock.Lock()
	resign := s.resign[name]
	s.lock.Unlock()
	resign()
}

func (s *memorySUT) Proposer() string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.proposer
}
