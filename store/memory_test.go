package store_test

import (
	"context"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The in-memory store's own writes, in this module, so mutation tests of
// the store package see them. Every store keeps the same promises in
// store/storetest, which is its own module.
var _ = Describe("The in-memory store", func() {
	var sut *memorySUT

	Context("with ring 8 in use", func() {
		BeforeEach(func() { sut = forMemoryAt(8) })

		It("writes a proposal of the next version, then its commit", func() {
			Expect(sut.TrySwap(stateAt(8, 0), stateAt(8, 9))).To(Succeed())
			Expect(sut.TrySwap(stateAt(8, 9), stateAt(9, 0))).To(Succeed())
			Expect(sut.Versions()).To(Equal([2]ring.Version{9, 0}))
		})

		It("refuses a write from a state it no longer holds, as another proposer wrote first", func() {
			Expect(sut.TrySwap(stateAt(7, 0), stateAt(7, 8))).To(MatchError(store.ErrConflict))
			Expect(sut.Versions()).To(Equal([2]ring.Version{8, 0}))
		})

		It("refuses a proposal that skips a version", func() {
			Expect(sut.TrySwap(stateAt(8, 0), stateAt(8, 10))).To(MatchError(store.ErrNotAStep))
			Expect(sut.Versions()).To(Equal([2]ring.Version{8, 0}))
		})

		It("refuses a proposal that also changes the version in use", func() {
			Expect(sut.TrySwap(stateAt(8, 0), stateAt(9, 9))).To(MatchError(store.ErrNotAStep))
			Expect(sut.Versions()).To(Equal([2]ring.Version{8, 0}))
		})
	})

	Context("with a change to ring 9 pending", func() {
		BeforeEach(func() { sut = forMemoryAt(8).Proposing(9) })

		It("refuses to write the pending proposal a second time, as each pair of versions is written once", func() {
			Expect(sut.TrySwap(stateAt(8, 9), stateAt(8, 9))).To(MatchError(store.ErrNotAStep))
		})
	})
})

type memorySUT struct {
	memory *store.Memory
}

func forMemoryAt(current ring.Version) *memorySUT {
	return &memorySUT{memory: store.NewMemory(stateAt(current, 0))}
}

func (s *memorySUT) Proposing(next ring.Version) *memorySUT {
	current, _ := s.read()
	Expect(s.TrySwap(stateAt(current, 0), stateAt(current, next))).WithOffset(1).To(Succeed())
	return s
}

func (s *memorySUT) TrySwap(from, to store.State) error {
	return s.memory.Swap(context.Background(), from, to)
}

// Versions are the version in use and the pending one (0: none).
func (s *memorySUT) Versions() [2]ring.Version {
	current, next := s.read()
	return [2]ring.Version{current, next}
}

func (s *memorySUT) read() (current, next ring.Version) {
	state, err := s.memory.Read(context.Background())
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return state.Current, state.Next
}

// stateAt is the state with version current in use and next pending (0:
// none).
func stateAt(current, next ring.Version) store.State {
	state := store.State{Current: current, Receivers: []string{"r-0", "r-1"}, Shards: 64}
	if next != 0 {
		state.Next = next
		state.NextReceivers = []string{"r-0", "r-1", "r-2"}
		state.NextShards = 64
	}
	return state
}
