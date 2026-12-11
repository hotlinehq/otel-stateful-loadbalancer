package ring

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// These three numbers are the upstream loadbalancing exporter's
// (opentelemetry-collector-contrib, consistent_hashing.go). Keeping them,
// and its way of placing points, gives every key the owner upstream gives
// it, so moving from that exporter moves no keys.
const (
	positions      = 131071 // places on the ring
	pointsPerOwner = 200    // places each receiver takes
	placesTried    = 10     // places a point tries, from its own on, before it is left out
)

var (
	// ErrNoReceivers is returned for an empty list: keys would have no owner.
	ErrNoReceivers = errors.New("a ring needs at least one receiver")
	// ErrEmptyReceiver is returned for a receiver with an empty name.
	ErrEmptyReceiver = errors.New("a receiver name is empty")
	// ErrDuplicateReceiver is returned for a receiver listed twice, which
	// would give it twice the keys.
	ErrDuplicateReceiver = errors.New("a receiver is listed twice")
)

// Ring maps a routing key to its one owner among a list of receivers. It
// is a value: it never changes after New, and is safe to share between
// goroutines.
type Ring struct {
	points []point
}

type point struct {
	place    uint32
	receiver string
}

// New builds the ring for a list of receiver addresses. The order of the
// list does not matter.
func New(receivers []string) (Ring, error) {
	if len(receivers) == 0 {
		return Ring{}, ErrNoReceivers
	}
	seen := make(map[string]bool, len(receivers))
	for _, receiver := range receivers {
		if receiver == "" {
			return Ring{}, ErrEmptyReceiver
		}
		if seen[receiver] {
			return Ring{}, fmt.Errorf("%w: %q", ErrDuplicateReceiver, receiver)
		}
		seen[receiver] = true
	}
	return Ring{points: place(receivers)}, nil
}

// Owner returns the receiver that owns a routing key: the first point at
// or after the key's place, going round to the first point past the end.
// A Ring not made by New owns nothing, and Owner returns "".
func (r Ring) Owner(key []byte) string {
	if len(r.points) == 0 {
		return ""
	}
	at := crc32.ChecksumIEEE(key) % positions
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].place >= at })
	if i == len(r.points) {
		i = 0
	}
	return r.points[i].receiver
}

// Shard gives a routing key's shard: its hash modulo shards. It depends
// only on the key and the count, never on the receivers, so a shard is a
// fixed group of keys, as a Kafka partition is (docs/decisions/exporter.md,
// decision 32). shards must be at least 1.
func Shard(key []byte, shards int) int {
	// In 64 bits every hash and every count fits, on any platform.
	return int(int64(crc32.ChecksumIEEE(key)) % int64(shards))
}

// ShardOwner returns the receiver that owns a shard, and so every key in
// it: the owner of the shard's number, written in decimal, on the ring.
// A ring change moves whole shards, with as few moves as it moves keys.
func (r Ring) ShardOwner(shard int) string {
	return r.Owner([]byte(strconv.Itoa(shard)))
}

// candidate is a point before collisions are settled.
type candidate struct {
	place    uint32
	hash     uint32
	receiver string
}

// place puts pointsPerOwner points of each receiver on the ring the way
// upstream does: candidates sorted by place, hash and name; a candidate
// whose place is taken takes the next free one, trying placesTried places
// in all, and is left out when all are taken.
func place(receivers []string) []point {
	var candidates []candidate
	index := make([]byte, 4)
	for _, receiver := range receivers {
		for i := range uint32(pointsPerOwner) {
			binary.LittleEndian.PutUint32(index, i)
			hash := crc32.Update(crc32.ChecksumIEEE([]byte(receiver)), crc32.IEEETable, index)
			candidates = append(candidates, candidate{place: hash % positions, hash: hash, receiver: receiver})
		}
	}
	slices.SortFunc(candidates, func(a, b candidate) int {
		if a.place != b.place {
			return cmp.Compare(a.place, b.place)
		}
		if a.hash != b.hash {
			return cmp.Compare(a.hash, b.hash)
		}
		return strings.Compare(a.receiver, b.receiver)
	})
	taken := make(map[uint32]bool, len(candidates))
	var points []point
	for _, c := range candidates {
		at := c.place
		for range placesTried {
			if !taken[at] {
				taken[at] = true
				points = append(points, point{place: at, receiver: c.receiver})
				break
			}
			at = (at + 1) % positions
		}
	}
	slices.SortFunc(points, func(a, b point) int { return cmp.Compare(a.place, b.place) })
	return points
}
