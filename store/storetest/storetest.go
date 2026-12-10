// Package storetest holds the promises every store keeps, as Ginkgo tests
// each store runs against itself (docs/decisions/store.md, decision 14).
// The spec's safety rests on them (docs/spec.md, "Why it holds").
package storetest

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Store is what these tests call on a store.
type Store interface {
	// Read returns the state as stored now, never a cached copy.
	Read(ctx context.Context) (store.State, error)
	// Watch sends the state now, then the newest state after each change,
	// and closes when ctx ends.
	Watch(ctx context.Context) (<-chan store.State, error)
	// Swap writes to only if the stored Current and Next are still from's
	// (store.ErrConflict), and only a proposal or a commit
	// (store.ErrNotAStep).
	Swap(ctx context.Context, from, to store.State) error
	// Gone returns those of receivers that can never accept a request
	// again.
	Gone(ctx context.Context, receivers []string) ([]string, error)
	// BecomeProposer waits until this process holds the proposer role; the
	// context it returns ends when the role is lost or ctx ends.
	BecomeProposer(ctx context.Context) (context.Context, error)
}

// Subject is one store under test.
type Subject struct {
	// Store and SecondProcess are two processes on the same stored state.
	Store         Store
	SecondProcess Store
	// DeleteReceiver makes a receiver gone, as deleting its pod does;
	// CreateReceiver makes one of that name present again.
	DeleteReceiver func(name string)
	CreateReceiver func(name string)
}

// ItKeepsTheStorePromises adds the promises as tests to the Describe or
// Context it is called in. start makes a store holding ring 8 of r-0, r-1
// and r-2, with no change pending.
func ItKeepsTheStorePromises(start func() Subject) {
	var sut *storeSUT
	BeforeEach(func() {
		sut = &storeSUT{subject: start(), proposers: map[string]context.CancelFunc{}}
		DeferCleanup(sut.Close)
	})

	It("reads the ring it was started with", func() {
		Expect(sut.Read()).To(Equal(store.State{Current: 8, Receivers: []string{"r-0", "r-1", "r-2"}}))
	})

	It("reads what another process wrote, never a cached copy", func() {
		sut.ProposeInSecondProcess("r-0", "r-1", "r-2", "r-3")
		Expect(sut.Read().Next).To(Equal(ring.Version(9)))
		Expect(sut.Read().NextReceivers).To(Equal([]string{"r-0", "r-1", "r-2", "r-3"}))
	})

	It("lets only one of two proposers win, since both read the same state", func() {
		before := sut.Read()
		Expect(sut.TryProposeFrom(before, "r-0", "r-1", "r-2", "r-3")).To(Succeed())
		Expect(sut.TryProposeFrom(before, "r-0", "r-1")).To(MatchError(store.ErrConflict))
		Expect(sut.Read().NextReceivers).To(Equal([]string{"r-0", "r-1", "r-2", "r-3"}))
	})

	It("lets exactly one of many proposers racing at once from two processes win", func() {
		Expect(sut.RaceProposers(20)).To(Equal(1))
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

	It("commits what was proposed", func() {
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		sut.CommitFrom(sut.Read())
		Expect(sut.Read()).To(Equal(store.State{Current: 9, Receivers: []string{"r-0", "r-1", "r-2", "r-3"}}))
	})

	It("hands out copies, so a reader cannot change the store", func() {
		read := sut.Read()
		read.Receivers[0] = "changed"
		Expect(sut.Read().Receivers).To(Equal([]string{"r-0", "r-1", "r-2"}))
	})

	It("shows a watcher the state now, then each change, even one another process made", func() {
		watch := sut.Watch()
		Eventually(watch).Should(Receive(HaveField("Current", ring.Version(8))))
		sut.ProposeInSecondProcess("r-0", "r-1", "r-2", "r-3")
		Eventually(watch).Should(Receive(HaveField("Next", ring.Version(9))))
		sut.CommitFrom(sut.Read())
		Eventually(watch).Should(Receive(HaveField("Current", ring.Version(9))))
	})

	It("shows a slow watcher the newest state, not a backlog", func() {
		watch := sut.Watch()
		sut.ProposeFrom(sut.Read(), "r-0", "r-1", "r-2", "r-3")
		sut.CommitFrom(sut.Read())
		sut.ProposeFrom(sut.Read(), "r-0", "r-1")
		Eventually(watch).Should(Receive(HaveField("Next", ring.Version(10))))
		Consistently(watch).ShouldNot(Receive())
	})

	It("closes a watch when its context ends", func() {
		watch := sut.WatchUntilStopped()
		sut.StopWatching()
		Eventually(watch).Should(BeClosed())
	})

	It("says which receivers are really gone", func() {
		sut.DeleteReceiver("r-1")
		Eventually(sut.Gone).WithArguments("r-0", "r-1", "r-2").Should(Equal([]string{"r-1"}))
	})

	It("no longer counts a receiver as gone once one of its name is created again", func() {
		sut.DeleteReceiver("r-1")
		Eventually(sut.Gone).WithArguments("r-1").Should(Equal([]string{"r-1"}))
		sut.CreateReceiver("r-1")
		Eventually(sut.Gone).WithArguments("r-0", "r-1", "r-2").Should(BeEmpty())
	})

	It("gives the proposer role to one process at a time", func() {
		sut.BecomeProposer("first")
		sut.StartBecomingProposerInSecondProcess("second")
		Consistently(sut.Proposer).Should(Equal("first"))
		sut.Resign("first")
		// A store may wait a few seconds before it retries the role.
		Eventually(sut.Proposer).WithTimeout(30 * time.Second).Should(Equal("second"))
	})

	It("tells the holder its role is lost when its context ends", func() {
		held := sut.BecomeProposer("first")
		sut.Resign("first")
		Eventually(held.Done()).Should(BeClosed())
	})

	It("stops waiting for the proposer role when the waiter gives up", func() {
		sut.BecomeProposer("first")
		Expect(sut.GiveUpWaitingForProposerInSecondProcess()).To(MatchError(context.Canceled))
	})
}

type storeSUT struct {
	subject   Subject
	stopWatch context.CancelFunc
	lock      sync.Mutex
	proposer  string
	proposers map[string]context.CancelFunc
	// ends are the cancel functions of every context the sut started:
	// Close ends them, so no watch or waiting proposer outlives the test.
	ends []context.CancelFunc
}

func (s *storeSUT) Close() {
	s.lock.Lock()
	defer s.lock.Unlock()
	for _, end := range s.ends {
		end()
	}
}

// background returns a context that Close ends.
func (s *storeSUT) background() (context.Context, context.CancelFunc) {
	ctx, end := context.WithCancel(context.Background())
	s.lock.Lock()
	defer s.lock.Unlock()
	s.ends = append(s.ends, end)
	return ctx, end
}

func (s *storeSUT) Read() store.State {
	state, err := s.subject.Store.Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return state
}

func (s *storeSUT) TryProposeFrom(from store.State, receivers ...string) error {
	to, err := store.Propose(from, receivers)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return s.subject.Store.Swap(context.Background(), from, to)
}

func (s *storeSUT) ProposeFrom(from store.State, receivers ...string) {
	Expect(s.TryProposeFrom(from, receivers...)).WithOffset(1).To(Succeed())
}

// ProposeInSecondProcess reads and proposes through the second process.
func (s *storeSUT) ProposeInSecondProcess(receivers ...string) {
	from, err := s.subject.SecondProcess.Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	to, err := store.Propose(from, receivers)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(s.subject.SecondProcess.Swap(context.Background(), from, to)).WithOffset(1).To(Succeed())
}

// CommitFrom commits the change pending in from, as a proposer does once
// every receiver of the ring in use answered its fence call.
func (s *storeSUT) CommitFrom(from store.State) {
	fencedAt := map[string]ring.Version{}
	for _, receiver := range from.Receivers {
		fencedAt[receiver] = from.Next
	}
	to, err := store.Commit(from, fencedAt, nil)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(s.subject.Store.Swap(context.Background(), from, to)).WithOffset(1).To(Succeed())
}

// RaceProposers starts n proposers at once, half in each process, each
// reading and then proposing a list of its own, and counts the winners.
func (s *storeSUT) RaceProposers(n int) int {
	var racers sync.WaitGroup
	var lock sync.Mutex
	won := 0
	start := make(chan struct{})
	for i := range n {
		process := s.subject.Store
		if i%2 == 1 {
			process = s.subject.SecondProcess
		}
		racers.Go(func() {
			<-start
			defer GinkgoRecover()
			from, err := process.Read(context.Background())
			Expect(err).NotTo(HaveOccurred())
			// A proposer that reads after the winner wrote sees the change
			// pending and stops there; that is a loss too.
			to, err := store.Propose(from, []string{"r-0", "r-1", "r-2", fmt.Sprintf("x-%d", i)})
			if err == nil && process.Swap(context.Background(), from, to) == nil {
				lock.Lock()
				won++
				lock.Unlock()
			}
		})
	}
	close(start)
	racers.Wait()
	return won
}

func (s *storeSUT) TrySwap(from, to store.State) error {
	return s.subject.Store.Swap(context.Background(), from, to)
}

func (s *storeSUT) Watch() <-chan store.State {
	ctx, _ := s.background()
	watch, err := s.subject.Store.Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return watch
}

func (s *storeSUT) WatchUntilStopped() <-chan store.State {
	ctx, stop := s.background()
	s.stopWatch = stop
	watch, err := s.subject.Store.Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return watch
}

func (s *storeSUT) StopWatching() { s.stopWatch() }

func (s *storeSUT) DeleteReceiver(name string) { s.subject.DeleteReceiver(name) }

func (s *storeSUT) CreateReceiver(name string) { s.subject.CreateReceiver(name) }

func (s *storeSUT) Gone(receivers ...string) []string {
	gone, err := s.subject.Store.Gone(context.Background(), receivers)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return gone
}

// BecomeProposer waits until name, in the first process, holds the role.
func (s *storeSUT) BecomeProposer(name string) context.Context {
	ctx, resign := s.background()
	held, err := s.subject.Store.BecomeProposer(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.hold(name, resign)
	return held
}

// StartBecomingProposerInSecondProcess waits for the role in the
// background, in the second process.
func (s *storeSUT) StartBecomingProposerInSecondProcess(name string) {
	ctx, resign := s.background()
	// uncaught: GinkgoRecover catches a failure in it, as in any test.
	go func() {
		defer GinkgoRecover()
		if _, err := s.subject.SecondProcess.BecomeProposer(ctx); err == nil {
			s.hold(name, resign)
		}
	}()
}

func (s *storeSUT) GiveUpWaitingForProposerInSecondProcess() error {
	ctx, giveUp := s.background()
	giveUp()
	_, err := s.subject.SecondProcess.BecomeProposer(ctx)
	return err
}

func (s *storeSUT) hold(name string, resign context.CancelFunc) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.proposer = name
	s.proposers[name] = resign
}

func (s *storeSUT) Resign(name string) {
	s.lock.Lock()
	resign := s.proposers[name]
	s.lock.Unlock()
	resign()
}

func (s *storeSUT) Proposer() string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.proposer
}
