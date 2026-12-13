package store_test

import (
	"math"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The change rules of docs/spec.md, "Changing the ring": propose, then
// the proposer fences every receiver of the old ring, then commit.
var _ = Describe("Changing the ring", func() {
	var sut *changeSUT

	Context("with ring 8 of three receivers in use", func() {
		BeforeEach(func() { sut = forRingInUse(8, "r-0", "r-1", "r-2") })

		It("proposes the next version with the new list", func() {
			sut.Propose("r-0", "r-1", "r-2", "r-3")
			Expect(sut.Next()).To(Equal(ring.Version(9)))
			Expect(sut.NextReceivers()).To(Equal([]string{"r-0", "r-1", "r-2", "r-3"}))
			Expect(sut.Current()).To(Equal(ring.Version(8)))
		})

		It("refuses a second proposal while one is pending: one change at a time", func() {
			sut.Propose("r-0", "r-1", "r-2", "r-3")
			Expect(sut.TryPropose("r-0", "r-1")).To(MatchError(store.ErrChangePending))
		})

		It("refuses a proposal of the ring already in use: the same list and shard count", func() {
			Expect(sut.TryPropose("r-2", "r-0", "r-1")).To(MatchError(store.ErrSameRing))
		})

		It("proposes the shard count with the list", func() {
			sut.Propose("r-0", "r-1", "r-2", "r-3")
			Expect(sut.NextShards()).To(Equal(64))
			Expect(sut.Shards()).To(Equal(64))
		})

		It("proposes a new shard count for the same list", func() {
			Expect(sut.TryProposeShards(128, "r-0", "r-1", "r-2")).To(Succeed())
			Expect(sut.NextShards()).To(Equal(128))
		})

		It("refuses a shard count below 1, which would leave keys with no shard", func() {
			Expect(sut.TryProposeShards(0, "r-0", "r-1", "r-2", "r-3")).To(MatchError(store.ErrShardCount))
			Expect(sut.TryProposeShards(store.MaxShards+1, "r-0", "r-1", "r-2", "r-3")).To(MatchError(store.ErrShardCount))
		})

		It("accepts 1 shard, the fewest", func() {
			Expect(sut.TryProposeShards(1, "r-0", "r-1", "r-2", "r-3")).To(Succeed())
		})

		It("accepts 4096 shards, the most", func() {
			Expect(sut.TryProposeShards(store.MaxShards, "r-0", "r-1", "r-2", "r-3")).To(Succeed())
		})

		It("refuses a proposal the ring could not be built from", func() {
			Expect(sut.TryPropose()).To(MatchError(ring.ErrNoReceivers))
			Expect(sut.TryPropose("r-0", "r-0")).To(MatchError(ring.ErrDuplicateReceiver))
		})

		It("refuses to commit with no change pending", func() {
			Expect(sut.TryCommit()).To(MatchError(store.ErrNoChange))
		})

		It("refuses to commit until every receiver of the old ring fenced, so no two owners overlap", func() {
			sut.Propose("r-0", "r-1", "r-2", "r-3")
			sut.Fence("r-0", 9)
			sut.Fence("r-1", 9)
			err := sut.TryCommit()
			Expect(err).To(MatchError(store.ErrNotAllFenced))
			Expect(err).To(MatchError(ContainSubstring("r-2")))
			Expect(sut.Current()).To(Equal(ring.Version(8)))
		})

		It("does not count a fence at an older version", func() {
			sut.Propose("r-0", "r-1", "r-2", "r-3")
			sut.Fence("r-0", 9)
			sut.Fence("r-1", 9)
			sut.Fence("r-2", 8)
			Expect(sut.TryCommit()).To(MatchError(store.ErrNotAllFenced))
		})

		It("commits once every receiver of the old ring fenced", func() {
			sut.Propose("r-0", "r-1", "r-2", "r-3")
			sut.FenceAll(9, "r-0", "r-1", "r-2")
			sut.Commit()
			Expect(sut.Current()).To(Equal(ring.Version(9)))
			Expect(sut.Receivers()).To(Equal([]string{"r-0", "r-1", "r-2", "r-3"}))
			Expect(sut.Next()).To(BeZero())
			Expect(sut.NextReceivers()).To(BeEmpty())
		})

		It("commits the new shard count with the ring", func() {
			Expect(sut.TryProposeShards(128, "r-0", "r-1", "r-2")).To(Succeed())
			sut.FenceAll(9, "r-0", "r-1", "r-2")
			sut.Commit()
			Expect(sut.Shards()).To(Equal(128))
			Expect(sut.NextShards()).To(BeZero())
		})

		It("commits when a receiver that did not fence is really gone", func() {
			sut.Propose("r-0", "r-1")
			sut.FenceAll(9, "r-0", "r-1")
			sut.CommitWithGone("r-2")
			Expect(sut.Current()).To(Equal(ring.Version(9)))
		})

		It("never lets the caller's list change the state afterwards", func() {
			receivers := []string{"r-0", "r-1", "r-2", "r-3"}
			sut.Propose(receivers...)
			receivers[0] = "changed"
			Expect(sut.NextReceivers()).To(Equal([]string{"r-0", "r-1", "r-2", "r-3"}))
		})
	})

	Context("with the largest version in use", func() {
		It("refuses a proposal, as the next version would wrap to 0 and read as no change", func() {
			sut := forRingInUse(math.MaxUint64, "r-0")
			Expect(sut.TryPropose("r-1")).To(MatchError(store.ErrNotAStep))
		})
	})

	Context("with no ring yet", func() {
		BeforeEach(func() { sut = forNoRing() })

		It("makes ring 1 right away, since no receiver has to fence", func() {
			sut.Propose("r-0", "r-1")
			sut.Commit()
			Expect(sut.Current()).To(Equal(ring.Version(1)))
			Expect(sut.Receivers()).To(Equal([]string{"r-0", "r-1"}))
		})

		It("only ever raises the version, change after change", func() {
			seen := sut.ChangeRepeatedly(20)
			Expect(seen).To(HaveLen(20))
			for i := 1; i < len(seen); i++ {
				Expect(seen[i]).To(BeNumerically(">", seen[i-1]))
			}
		})
	})
})

type changeSUT struct {
	state store.State
	// fencedAt is what the proposer keeps: per receiver, the highest
	// version whose fence call it answered.
	fencedAt map[string]ring.Version
}

func forNoRing() *changeSUT {
	return &changeSUT{fencedAt: map[string]ring.Version{}}
}

func forRingInUse(version ring.Version, receivers ...string) *changeSUT {
	return &changeSUT{
		state:    store.State{Current: version, Receivers: receivers, Shards: 64},
		fencedAt: map[string]ring.Version{},
	}
}

func (s *changeSUT) TryPropose(receivers ...string) error {
	return s.TryProposeShards(64, receivers...)
}

func (s *changeSUT) TryProposeShards(shards int, receivers ...string) error {
	next, err := store.Propose(s.state, receivers, shards)
	if err == nil {
		s.state = next
	}
	return err
}

func (s *changeSUT) Propose(receivers ...string) {
	Expect(s.TryPropose(receivers...)).WithOffset(1).To(Succeed())
}

// Fence records what the proposer keeps when a receiver answers its
// fence call at v.
func (s *changeSUT) Fence(receiver string, v ring.Version) {
	s.fencedAt[receiver] = v
}

func (s *changeSUT) FenceAll(v ring.Version, receivers ...string) {
	for _, receiver := range receivers {
		s.Fence(receiver, v)
	}
}

func (s *changeSUT) TryCommitWithGone(gone ...string) error {
	next, err := store.Commit(s.state, s.fencedAt, gone)
	if err == nil {
		s.state = next
	}
	return err
}

func (s *changeSUT) TryCommit() error {
	return s.TryCommitWithGone()
}

func (s *changeSUT) CommitWithGone(gone ...string) {
	Expect(s.TryCommitWithGone(gone...)).WithOffset(1).To(Succeed())
}

func (s *changeSUT) Commit() {
	Expect(s.TryCommit()).WithOffset(1).To(Succeed())
}

// ChangeRepeatedly grows the ring by one receiver n times, each change
// fenced by every old receiver, and returns the versions in use after each.
func (s *changeSUT) ChangeRepeatedly(n int) []ring.Version {
	var seen []ring.Version
	receivers := []string{}
	for i := range n {
		old := receivers
		receivers = append(append([]string{}, old...), "r-"+string(rune('a'+i)))
		Expect(s.TryPropose(receivers...)).WithOffset(1).To(Succeed())
		s.FenceAll(s.state.Next, old...)
		Expect(s.TryCommit()).WithOffset(1).To(Succeed())
		seen = append(seen, s.state.Current)
	}
	return seen
}

func (s *changeSUT) Current() ring.Version   { return s.state.Current }
func (s *changeSUT) Next() ring.Version      { return s.state.Next }
func (s *changeSUT) Receivers() []string     { return s.state.Receivers }
func (s *changeSUT) NextReceivers() []string { return s.state.NextReceivers }
func (s *changeSUT) Shards() int             { return s.state.Shards }
func (s *changeSUT) NextShards() int         { return s.state.NextShards }
