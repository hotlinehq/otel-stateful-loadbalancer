package shardqueue_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/shardqueue"
	"go.opentelemetry.io/collector/extension/xextension/storage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The shard queues on disk", func() {
	var sut *queuesSUT
	BeforeEach(func() { sut = forQueues() })

	It("gives back each shard's items oldest first", func() {
		sut.Add("a1", "b1", "a2")
		Expect(sut.Queued(0)).To(Equal([]string{"a1", "a2"}))
		Expect(sut.Queued(1)).To(Equal([]string{"b1"}))
	})

	It("keeps the items and their order across a restart", func() {
		sut.Add("a1", "b1", "a2")
		sut.Restart()
		Expect(sut.Queued(0)).To(Equal([]string{"a1", "a2"}))
		Expect(sut.FiledBy()).To(Equal(4))
	})

	It("removes an item only from its own shard", func() {
		sut.Add("a1", "b1", "a2")
		sut.Remove(0)
		Expect(sut.Queued(0)).To(Equal([]string{"a2"}))
		Expect(sut.Queued(1)).To(Equal([]string{"b1"}))
	})

	It("leaves an empty queue as it is when asked to remove", func() {
		sut.Remove(2)
		sut.Remove(40)
		Expect(sut.Queued(2)).To(BeEmpty())
		Expect(sut.Queued(40)).To(BeEmpty())
	})

	It("keeps the oldest timestamp of each item", func() {
		sut.AddAt(time.Unix(100, 0), "a1")
		sut.AddAt(time.Time{}, "a2")
		Expect(sut.OldestAtHead(0)).To(Equal(time.Unix(100, 0)))
		sut.Remove(0)
		Expect(sut.OldestAtHead(0)).To(BeZero())
	})

	It("refuses a batch that would take one shard over its limit, and writes none of its parts", func() {
		sut.Add("a" + strings.Repeat("x", 95))
		Expect(sut.TryAdd("b1", "a2")).To(MatchError(shardqueue.ErrFull))
		Expect(sut.Queued(1)).To(BeEmpty())
		Expect(sut.TryAdd("b1")).To(Succeed())
	})

	It("takes one item of any size into an empty queue, so no item is refused for ever", func() {
		Expect(sut.TryAdd("a" + strings.Repeat("x", 500))).To(Succeed())
	})

	It("frees a shard's room as its items leave", func() {
		sut.Add("a" + strings.Repeat("x", 95))
		sut.Remove(0)
		sut.Add("a" + strings.Repeat("x", 95))
		sut.Restart()
		Expect(sut.TryAdd("a1")).To(MatchError(shardqueue.ErrFull))
	})

	It("tells a shard's sender when items arrive", func() {
		added := sut.Added(1)
		sut.Add("b1")
		Expect(added).To(Receive())
	})

	It("refuses items split by another shard count than the queued ones", func() {
		sut.Add("a1")
		Expect(sut.TryAddSplitBy(8, "a2")).To(MatchError(shardqueue.ErrFiledByOther))
	})

	It("takes any shard count while empty", func() {
		Expect(sut.TryAddSplitBy(8, "h1")).To(Succeed())
		Expect(sut.FiledBy()).To(Equal(8))
	})

	It("says nothing is written when the disk refuses a batch", func() {
		sut.BreakWrites()
		Expect(sut.TryAdd("a1")).To(MatchError(errBrokenDisk))
		Expect(sut.FiledBy()).To(BeZero())
		Expect(sut.Queued(0)).To(BeEmpty())
	})

	It("says when an item cannot be read from disk", func() {
		sut.Add("a1")
		sut.BreakReads()
		Expect(sut.TryHead(0)).To(MatchError(errBrokenDisk))
		Expect(sut.TryRemove(0)).To(MatchError(errBrokenDisk))
	})

	It("keeps an item when the disk refuses its removal", func() {
		sut.Add("a1")
		sut.BreakWrites()
		Expect(sut.TryRemove(0)).To(MatchError(errBrokenDisk))
		sut.RepairDisk()
		Expect(sut.Queued(0)).To(Equal([]string{"a1"}))
	})

	It("refuses to open queues whose numbers on disk are not numbers, or below 0", func() {
		sut.WriteByHand("signal/queues", "many")
		Expect(sut.TryRestart()).To(MatchError(shardqueue.ErrUnreadable))
		sut.WriteByHand("signal/queues", "-1")
		Expect(sut.TryRestart()).To(MatchError(shardqueue.ErrUnreadable))
		sut.WriteByHand("signal/queues", "1")
		sut.WriteByHand("signal/0/tail", "?")
		Expect(sut.TryRestart()).To(MatchError(shardqueue.ErrUnreadable))
	})

	It("refuses to open queues it cannot read", func() {
		sut.BreakReads()
		Expect(sut.TryRestart()).To(MatchError(errBrokenDisk))
		sut.RepairDisk()
		sut.BreakReadsOf("signal/queues")
		Expect(sut.TryRestart()).To(MatchError(errBrokenDisk))
		sut.RepairDisk()
		sut.BreakReadsOf("signal/refiling_to")
		Expect(sut.TryRestart()).To(MatchError(errBrokenDisk))
		sut.RepairDisk()
		sut.Add("a1")
		sut.BreakReadsOf("signal/0/head")
		Expect(sut.TryRestart()).To(MatchError(errBrokenDisk))
	})

	It("says an item on disk it did not write cannot be read", func() {
		sut.Add("a1")
		sut.WriteByHand("signal/0/0", "x")
		Expect(sut.TryHead(0)).To(MatchError(shardqueue.ErrUnreadable))
		// The format byte, then a timestamp cut short.
		sut.WriteByHand("signal/0/0", "\x02\x80")
		Expect(sut.TryHead(0)).To(MatchError(shardqueue.ErrUnreadable))
		sut.Remove(0)
		Expect(sut.Queued(0)).To(BeEmpty())
	})

	Context("refiled by a new shard count", func() {
		It("moves every item to its shard under the new count, keeping each shard's order", func() {
			sut.Add("a1", "b1", "e1", "a2", "e2")
			sut.Refile(8)
			Expect(sut.FiledBy()).To(Equal(8))
			Expect(sut.Queued(0)).To(Equal([]string{"a1", "a2"}))
			Expect(sut.Queued(4)).To(Equal([]string{"e1", "e2"}))
			Expect(sut.Queued(1)).To(Equal([]string{"b1"}))
		})

		It("leaves no item behind in a shard the new count does not have", func() {
			sut.AddSplitBy(8, "h1", "a1")
			sut.Refile(4)
			Expect(sut.Queued(3)).To(Equal([]string{"h1"}))
			sut.Restart()
			Expect(sut.Queued(3)).To(Equal([]string{"h1"}))
			Expect(sut.Queued(0)).To(Equal([]string{"a1"}))
			Expect(sut.Queued(7)).To(BeEmpty())
		})

		It("keeps telling a shard's sender of new items after the shard went and came back", func() {
			sut.AddSplitBy(8, "h1")
			added := sut.Added(7)
			Expect(added).To(Receive())
			sut.Refile(4)
			sut.Refile(8)
			Expect(added).To(Receive())
			sut.Remove(7)
			sut.AddSplitBy(8, "h2")
			Expect(added).To(Receive())
		})

		It("starts a shard that comes back afresh, over what it left on disk", func() {
			sut.AddSplitBy(8, "h1", "h2")
			sut.Refile(4)
			sut.Refile(8)
			sut.Restart()
			Expect(sut.Queued(7)).To(Equal([]string{"h1", "h2"}))
		})

		It("keeps every item once across a crash in the middle, and finishes when run again", func() {
			sut.Add("a1", "b1", "c1", "a2", "b2")
			sut.CrashAfterWrites(3)
			Expect(sut.TryRefile(8)).To(MatchError(errBrokenDisk))
			sut.RepairDisk()
			sut.Restart()
			Expect(sut.AllQueued()).To(ConsistOf("a1", "b1", "c1", "a2", "b2"))
			sut.Refile(8)
			Expect(sut.Queued(0)).To(Equal([]string{"a1", "a2"}))
			Expect(sut.AllQueued()).To(ConsistOf("a1", "b1", "c1", "a2", "b2"))
		})

		It("goes on from where it stopped when run again by the same count, keeping each shard's order", func() {
			sut.Add("a1", "a2", "a3")
			// The mark, then the first item's move.
			sut.CrashAfterWrites(2)
			Expect(sut.TryRefile(8)).To(MatchError(errBrokenDisk))
			sut.RepairDisk()
			sut.Restart()
			sut.Refile(8)
			Expect(sut.Queued(0)).To(Equal([]string{"a1", "a2", "a3"}))
		})

		It("is not settled by either count after it stopped, takes nothing, and refiles every item by any count it is run with", func() {
			sut.Add("e1", "a1")
			sut.CrashAfterWrites(2)
			Expect(sut.TryRefile(8)).To(MatchError(errBrokenDisk))
			sut.RepairDisk()
			sut.Restart()
			Expect(sut.Settled(4)).To(BeFalse())
			Expect(sut.Settled(8)).To(BeFalse())
			Expect(sut.TryAdd("b1")).To(MatchError(shardqueue.ErrFiledByOther))
			// The store went back to 4 shards before the refile to 8 finished.
			sut.Refile(4)
			Expect(sut.Settled(4)).To(BeTrue())
			Expect(sut.Queued(0)).To(ConsistOf("e1", "a1"))
			Expect(sut.Queued(4)).To(BeEmpty())
		})

		Context("after a refile stopped and the count changed again", func() {
			// "e" is shard 0 of 4, and shard 4 of both 8 and 16. Three items
			// of one key wait in shard 0; a refile to 8 moves the first to
			// shard 4 and stops.
			BeforeEach(func() {
				sut.Add("e1", "e2", "e3")
				// The mark, then the first item's move.
				sut.CrashAfterWrites(2)
				Expect(sut.TryRefile(8)).To(MatchError(errBrokenDisk))
				sut.RepairDisk()
				sut.Restart()
			})

			It("finishes the stopped refile by its own count first, so a key's older parts stay ahead of its newer ones", func() {
				sut.Refile(16)
				Expect(sut.Queued(4)).To(Equal([]string{"e1", "e2", "e3"}))
			})

			It("keeps a key's order when it stops again while finishing", func() {
				// The second item's move, then a crash.
				sut.CrashAfterWrites(1)
				Expect(sut.TryRefile(16)).To(MatchError(errBrokenDisk))
				sut.RepairDisk()
				sut.Restart()
				sut.Refile(16)
				Expect(sut.Queued(4)).To(Equal([]string{"e1", "e2", "e3"}))
			})

			It("keeps a key's order when the count goes back to the one it was filed by", func() {
				sut.Refile(4)
				Expect(sut.Queued(0)).To(Equal([]string{"e1", "e2", "e3"}))
			})

			It("counts the parts it drops while finishing and while refiling again", func() {
				// e1 was refiled to 8 already; e2 was still to refile.
				sut.WriteByHand("signal/4/0", "x")
				sut.WriteByHand("signal/0/1", "x")
				Expect(sut.Refile(16)).To(Equal(2))
				Expect(sut.Queued(4)).To(Equal([]string{"e3"}))
			})
		})

		It("drops an item that cannot be read or split, and counts it", func() {
			sut.Add("a1", "a2", "b1")
			sut.WriteByHand("signal/0/0", "x")
			sut.Add("!bad")
			Expect(sut.Refile(8)).To(Equal(2))
			Expect(sut.AllQueued()).To(ConsistOf("a2", "b1"))
		})

		It("says when the disk refuses it", func() {
			sut.Add("a1")
			sut.BreakWrites()
			Expect(sut.TryRefile(8)).To(MatchError(errBrokenDisk))
			sut.RepairDisk()
			sut.BreakReadsOf("signal/0/0")
			Expect(sut.TryRefile(8)).To(MatchError(errBrokenDisk))
		})

		It("says when the disk refuses its last write", func() {
			sut.Add("a1")
			sut.CrashAfterWrites(2)
			Expect(sut.TryRefile(8)).To(MatchError(errBrokenDisk))
		})
	})
})

var errBrokenDisk = errors.New("broken disk")

// errCannotSplit is what split gives for a record that starts with "!".
var errCannotSplit = errors.New("cannot split")

// queuesSUT holds one signal's queues on a disk kept in memory, with a
// limit of 100 bytes per shard. Each item is a list of records split by
// "|"; a record's shard is its first letter's place in the alphabet modulo
// the shard count, so "a" is shard 0 and "e" is shard 4 of 8. A record
// starting with "!" cannot be split.
type queuesSUT struct {
	disk   *memoryDisk
	queues *shardqueue.Queues
}

func forQueues() *queuesSUT {
	s := &queuesSUT{disk: &memoryDisk{values: map[string][]byte{}, writesLeft: -1}}
	s.Restart()
	return s
}

func (s *queuesSUT) TryRestart() error {
	queues, err := shardqueue.Open(context.Background(), s.disk, "signal", 100)
	if err == nil {
		s.queues = queues
	}
	return err
}

// Restart opens the queues again on the same disk, as after a crash.
func (s *queuesSUT) Restart() { Expect(s.TryRestart()).WithOffset(1).To(Succeed()) }

func (s *queuesSUT) TryAddSplitBy(shards int, records ...string) error {
	parts, err := split([]byte(strings.Join(records, "|")), shards)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return s.queues.Add(context.Background(), shards, parts)
}

func (s *queuesSUT) TryAdd(records ...string) error { return s.TryAddSplitBy(4, records...) }

func (s *queuesSUT) AddSplitBy(shards int, records ...string) {
	Expect(s.TryAddSplitBy(shards, records...)).WithOffset(1).To(Succeed())
}

// Add adds one item per record, split by 4 shards.
func (s *queuesSUT) Add(records ...string) {
	for _, record := range records {
		Expect(s.queues.Add(context.Background(), 4, map[int]shardqueue.Item{shardOf(record, 4): {Data: []byte(record)}})).WithOffset(1).To(Succeed())
	}
}

func (s *queuesSUT) AddAt(oldest time.Time, record string) {
	Expect(s.queues.Add(context.Background(), 4, map[int]shardqueue.Item{shardOf(record, 4): {Oldest: oldest, Data: []byte(record)}})).WithOffset(1).To(Succeed())
}

func (s *queuesSUT) FiledBy() int { return s.queues.FiledBy() }

func (s *queuesSUT) Settled(shards int) bool { return s.queues.Settled(shards) }

func (s *queuesSUT) Added(shard int) <-chan struct{} { return s.queues.Added(shard) }

func (s *queuesSUT) TryHead(shard int) error {
	_, _, err := s.queues.Head(context.Background(), shard)
	return err
}

func (s *queuesSUT) TryRemove(shard int) error { return s.queues.Remove(context.Background(), shard) }

func (s *queuesSUT) Remove(shard int) { Expect(s.TryRemove(shard)).WithOffset(1).To(Succeed()) }

func (s *queuesSUT) OldestAtHead(shard int) time.Time {
	item, ok, err := s.queues.Head(context.Background(), shard)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(ok).WithOffset(1).To(BeTrue())
	return item.Oldest
}

// Queued lists a shard's records, oldest first, reading it from a fresh
// open of the same disk so nothing is taken out of the queues under test.
func (s *queuesSUT) Queued(shard int) []string {
	copied := &memoryDisk{values: s.disk.snapshot(), writesLeft: -1}
	queues, err := shardqueue.Open(context.Background(), copied, "signal", 100)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	var records []string
	for {
		item, ok, err := queues.Head(context.Background(), shard)
		if !ok {
			return records
		}
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		records = append(records, strings.Split(string(item.Data), "|")...)
		Expect(queues.Remove(context.Background(), shard)).WithOffset(1).To(Succeed())
	}
}

// AllQueued lists every record in the first 16 shards.
func (s *queuesSUT) AllQueued() []string {
	var records []string
	for shard := range 16 {
		records = append(records, s.Queued(shard)...)
	}
	return records
}

func (s *queuesSUT) TryRefile(shards int) error {
	_, err := s.queues.Refile(context.Background(), shards, split)
	return err
}

// Refile refiles by shards and gives the number of items dropped.
func (s *queuesSUT) Refile(shards int) int {
	dropped, err := s.queues.Refile(context.Background(), shards, split)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return dropped
}

func (s *queuesSUT) WriteByHand(key, value string) { s.disk.set(key, []byte(value)) }

func (s *queuesSUT) BreakWrites()            { s.disk.setWritesLeft(0) }
func (s *queuesSUT) CrashAfterWrites(n int)  { s.disk.setWritesLeft(n) }
func (s *queuesSUT) BreakReads()             { s.disk.setBrokenRead("*") }
func (s *queuesSUT) BreakReadsOf(key string) { s.disk.setBrokenRead(key) }
func (s *queuesSUT) RepairDisk() {
	s.disk.setWritesLeft(-1)
	s.disk.setBrokenRead("")
}

func shardOf(record string, shards int) int { return int(record[0]-'a') % shards }

// split files records by their first letter.
func split(data []byte, shards int) (map[int]shardqueue.Item, error) {
	byShard := map[int][]string{}
	for record := range strings.SplitSeq(string(data), "|") {
		if strings.HasPrefix(record, "!") {
			return nil, errCannotSplit
		}
		byShard[shardOf(record, shards)] = append(byShard[shardOf(record, shards)], record)
	}
	parts := map[int]shardqueue.Item{}
	for shard, records := range byShard {
		parts[shard] = shardqueue.Item{Data: []byte(strings.Join(records, "|"))}
	}
	return parts, nil
}

// memoryDisk stands in for a storage client. writesLeft counts the
// batches that still work, -1 for all; brokenRead fails reads of one key,
// or of all with "*".
type memoryDisk struct {
	lock       sync.Mutex
	values     map[string][]byte
	writesLeft int
	brokenRead string
}

func (m *memoryDisk) Get(_ context.Context, key string) ([]byte, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	if m.brokenRead == "*" || m.brokenRead == key {
		return nil, errBrokenDisk
	}
	return m.values[key], nil
}

func (m *memoryDisk) Batch(_ context.Context, operations ...*storage.Operation) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	if m.writesLeft == 0 {
		return errBrokenDisk
	}
	if m.writesLeft > 0 {
		m.writesLeft--
	}
	for _, operation := range operations {
		if operation.Type == storage.Delete {
			delete(m.values, operation.Key)
			continue
		}
		m.values[operation.Key] = slices.Clone(operation.Value)
	}
	return nil
}

func (m *memoryDisk) set(key string, value []byte) {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.values[key] = value
}

func (m *memoryDisk) snapshot() map[string][]byte {
	m.lock.Lock()
	defer m.lock.Unlock()
	return maps.Clone(m.values)
}

func (m *memoryDisk) setWritesLeft(n int) {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.writesLeft = n
}

func (m *memoryDisk) setBrokenRead(key string) {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.brokenRead = key
}
