package run_test

import (
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The oldest record age of a repeat", func() {
	var sut ageSUT
	BeforeEach(func() { sut = forAge() })

	It("splits the down receiver's shards from the others", func() {
		sut.At(1, age(0, "down", 0.2), age(1, "up", 0.1))
		sut.At(2, age(0, "down", 25), age(1, "up", 0.4))
		oldest := sut.Of("down", 0)
		Expect(oldest.MaxSeconds).To(Equal(25.0))
		Expect(oldest.MaxAffectedSeconds).To(Equal(25.0))
		Expect(oldest.MaxOthersSeconds).To(Equal(0.4))
	})

	It("says how long after the fault ended the affected shards were back under a second", func() {
		sut.At(20, age(0, "down", 30))
		sut.At(21, age(0, "down", 12))
		sut.At(23, age(0, "down", 0.3))
		Expect(sut.Of("down", 20*time.Second).CatchUpSeconds).To(Equal(3.0))
	})

	It("says -1 when the affected shards never caught up", func() {
		sut.At(20, age(0, "down", 30))
		Expect(sut.Of("down", 20*time.Second).CatchUpSeconds).To(Equal(-1.0))
	})

	It("counts as affected, in a ring change, the shards that moved to another owner", func() {
		sut.At(1, age(0, "a", 0.1), age(1, "a", 0.1))
		sut.At(2, age(0, "e", 4), age(1, "a", 0.2))
		oldest := sut.Of("", 2*time.Second)
		Expect(oldest.MaxAffectedSeconds).To(Equal(4.0))
		Expect(oldest.MaxOthersSeconds).To(Equal(0.2))
	})

	It("counts a ring change's catch-up from when a moved shard is first seen with its new owner", func() {
		sut.At(20, age(0, "a", 0.3), age(1, "a", 0.1))
		sut.At(21, age(0, "e", 0.2), age(1, "a", 0.1))
		sut.At(22, age(0, "e", 4), age(1, "a", 0.1))
		sut.At(25, age(0, "e", 0.5), age(1, "a", 0.1))
		Expect(sut.Of("", 20*time.Second).CatchUpSeconds).To(Equal(4.0))
	})

	It("keeps the most memory held and the largest queue on disk", func() {
		sut.AtWithMemory(1, 50<<20, 1<<20)
		sut.AtWithMemory(2, 70<<20, 3<<20)
		sut.AtWithMemory(3, 60<<20, 0)
		resident, queue := run.PeaksOf(sut.samples)
		Expect(resident).To(Equal(70.0))
		Expect(queue).To(Equal(3.0))
	})
})

type ageSUT struct{ samples []run.Sample }

func forAge() ageSUT { return ageSUT{} }

func age(shard int64, owner string, seconds float64) run.ShardAge {
	return run.ShardAge{Shard: shard, Owner: owner, Signal: "logs", Seconds: seconds}
}

func (s *ageSUT) At(second int, ages ...run.ShardAge) {
	s.samples = append(s.samples, run.Sample{At: time.Duration(second) * time.Second, Snapshot: run.Snapshot{Ages: ages}})
}

func (s *ageSUT) AtWithMemory(second int, resident, queue float64) {
	s.samples = append(s.samples, run.Sample{
		At: time.Duration(second) * time.Second, Snapshot: run.Snapshot{ResidentBytes: resident}, QueueBytes: queue,
	})
}

func (s ageSUT) Of(down string, faultEnd time.Duration) run.OldestAge {
	return run.OldestAgeOf(s.samples, down, faultEnd)
}
