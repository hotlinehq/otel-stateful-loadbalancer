package ring_test

import (
	"bufio"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The hash ring that picks one owner per routing key", func() {
	var sut ringSUT
	BeforeEach(func() { sut = forReceivers("r-0:4318", "r-1:4318", "r-2:4318") })

	It("picks the same owner for a key every time", func() {
		Expect(sut.Owner("checkout|shop|/orders")).To(Equal(sut.Owner("checkout|shop|/orders")))
	})

	It("picks the same owners whatever the order of the receiver list, since every sender builds its own ring", func() {
		shuffled := forReceivers("r-2:4318", "r-0:4318", "r-1:4318")
		Expect(shuffled.OwnersOf(sut.SampleKeys())).To(Equal(sut.OwnersOf(sut.SampleKeys())))
	})

	It("picks the same owner as the upstream loadbalancing exporter, so moving from it moves no keys", func() {
		for _, sample := range upstreamSamples() {
			Expect(sut.UpstreamOwner(sample)).To(Equal(sample.owner), "key %q of %d receivers", sample.key, len(sample.receivers))
		}
	})

	It("splits keys the same way whatever the order when two receiver names hash alike", func() {
		// These two names have the same crc32, so only the name orders
		// their points on the ring.
		alike := forReceivers("receiver-7992:4318", "receiver-11660020:4318")
		swapped := forReceivers("receiver-11660020:4318", "receiver-7992:4318")
		Expect(swapped.OwnersOf(sut.SampleKeys())).To(Equal(alike.OwnersOf(sut.SampleKeys())))
	})

	It("moves only some keys when a receiver is added", func() {
		grown := forReceivers("r-0:4318", "r-1:4318", "r-2:4318", "r-3:4318")
		Expect(grown.KeysMovedFrom(sut)).To(BeNumerically("<", len(sut.SampleKeys())/2))
		Expect(grown.KeysMovedTo(sut, "r-0:4318", "r-1:4318", "r-2:4318")).To(BeZero())
	})

	It("still gives every key an owner from the list when the places on the ring run out", func() {
		// 660 receivers want 132,000 places; the ring has 131,071.
		crowded := forReceivers(manyReceivers(660)...)
		Expect(crowded.OwnersOf(sut.SampleKeys())).To(HaveEach(BeElementOf(manyReceivers(660))))
	})

	It("puts a key in the same shard whatever the receivers, since a shard is a fixed group of keys", func() {
		Expect(ring.Shard([]byte("checkout|shop|/orders"), 64)).To(Equal(ring.Shard([]byte("checkout|shop|/orders"), 64)))
		Expect(sut.ShardsOf(sut.SampleKeys(), 64)).To(HaveEach(BeNumerically("<", 64)))
		Expect(sut.ShardsOf(sut.SampleKeys(), 64)).To(ContainElements(0, 63))
	})

	It("gives every shard one owner from the list, picked the same way by every sender", func() {
		shuffled := forReceivers("r-2:4318", "r-0:4318", "r-1:4318")
		Expect(shuffled.ShardOwners(64)).To(Equal(sut.ShardOwners(64)))
		Expect(sut.ShardOwners(64)).To(HaveEach(BeElementOf("r-0:4318", "r-1:4318", "r-2:4318")))
	})

	It("spreads the shards over every receiver", func() {
		Expect(sut.ShardOwners(64)).To(ContainElements("r-0:4318", "r-1:4318", "r-2:4318"))
	})

	It("moves whole shards only to the new receiver when one is added", func() {
		grown := forReceivers("r-0:4318", "r-1:4318", "r-2:4318", "r-3:4318")
		Expect(grown.ShardsMovedTo(sut, 64, "r-0:4318", "r-1:4318", "r-2:4318")).To(BeZero())
		Expect(grown.ShardOwners(64)).To(ContainElement("r-3:4318"))
	})

	It("owns nothing when it was not built from a list", func() {
		Expect(ring.Ring{}.Owner([]byte("checkout|shop|/orders"))).To(BeEmpty())
	})

	It("refuses an empty receiver list, which would leave keys with no owner", func() {
		_, err := ring.New(nil)
		Expect(err).To(MatchError(ring.ErrNoReceivers))
	})

	It("refuses a receiver listed twice, which would give it twice the keys", func() {
		_, err := ring.New([]string{"r-0:4318", "r-1:4318", "r-0:4318"})
		Expect(err).To(MatchError(ring.ErrDuplicateReceiver))
	})

	It("refuses an empty receiver name", func() {
		_, err := ring.New([]string{"r-0:4318", ""})
		Expect(err).To(MatchError(ring.ErrEmptyReceiver))
	})
})

type ringSUT struct {
	ring  ring.Ring
	built map[string]ringSUT
}

func forReceivers(receivers ...string) ringSUT {
	r, err := ring.New(receivers)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return ringSUT{ring: r, built: map[string]ringSUT{}}
}

func (s ringSUT) Owner(key string) string {
	return s.ring.Owner([]byte(key))
}

func (s ringSUT) SampleKeys() []string {
	keys := make([]string, 0, 1000)
	for i := range 1000 {
		keys = append(keys, fmt.Sprintf("integration-%d|domain-%d|/route/%d", i%13, i%3, i))
	}
	return keys
}

func (s ringSUT) OwnersOf(keys []string) []string {
	owners := make([]string, 0, len(keys))
	for _, key := range keys {
		owners = append(owners, s.Owner(key))
	}
	return owners
}

// KeysMovedFrom counts the sample keys whose owner differs from before.
func (s ringSUT) KeysMovedFrom(before ringSUT) int {
	moved := 0
	for _, key := range s.SampleKeys() {
		if s.Owner(key) != before.Owner(key) {
			moved++
		}
	}
	return moved
}

// KeysMovedTo counts the sample keys that moved from one old receiver to
// another old receiver: adding a receiver should only move keys to it.
func (s ringSUT) KeysMovedTo(before ringSUT, old ...string) int {
	moved := 0
	for _, key := range s.SampleKeys() {
		now := s.Owner(key)
		if now != before.Owner(key) && slices.Contains(old, now) {
			moved++
		}
	}
	return moved
}

func (s ringSUT) ShardsOf(keys []string, shards int) []int {
	of := make([]int, 0, len(keys))
	for _, key := range keys {
		of = append(of, ring.Shard([]byte(key), shards))
	}
	return of
}

// ShardOwners lists the owner of each shard, in shard order.
func (s ringSUT) ShardOwners(shards int) []string {
	owners := make([]string, 0, shards)
	for shard := range shards {
		owners = append(owners, s.ring.ShardOwner(shard))
	}
	return owners
}

// ShardsMovedTo counts the shards that moved from one old receiver to
// another old receiver.
func (s ringSUT) ShardsMovedTo(before ringSUT, shards int, old ...string) int {
	moved := 0
	for shard := range shards {
		now := s.ring.ShardOwner(shard)
		if now != before.ring.ShardOwner(shard) && slices.Contains(old, now) {
			moved++
		}
	}
	return moved
}

func manyReceivers(n int) []string {
	receivers := make([]string, 0, n)
	for i := range n {
		receivers = append(receivers, fmt.Sprintf("r-%d:4318", i))
	}
	return receivers
}

// UpstreamOwner builds the sample's ring, once per list, and asks it.
func (s ringSUT) UpstreamOwner(sample upstreamSample) string {
	key := strings.Join(sample.receivers, ",")
	built, ok := s.built[key]
	if !ok {
		built = forReceivers(sample.receivers...)
		s.built[key] = built
	}
	return built.Owner(sample.key)
}

type upstreamSample struct {
	receivers []string
	key       string
	owner     string
}

func upstreamSamples() []upstreamSample {
	file, err := os.Open("testdata/upstream-owners.txt")
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	DeferCleanup(file.Close)
	var samples []upstreamSample
	var receivers []string
	lines := bufio.NewScanner(file)
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		line := lines.Text()
		switch {
		case strings.HasPrefix(line, "#"):
		case strings.HasPrefix(line, "receivers "):
			receivers = strings.Split(strings.TrimPrefix(line, "receivers "), ",")
		default:
			key, owner, found := strings.Cut(line, "\t")
			Expect(found).WithOffset(1).To(BeTrue(), "line %q", line)
			samples = append(samples, upstreamSample{receivers: receivers, key: key, owner: owner})
		}
	}
	Expect(lines.Err()).WithOffset(1).NotTo(HaveOccurred())
	Expect(samples).WithOffset(1).To(HaveLen(525))
	return samples
}
