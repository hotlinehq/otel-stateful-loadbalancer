// Package shardqueue keeps one queue on disk per shard of one signal's
// data (docs/decisions/exporter.md, decision 32). A shard is a fixed group
// of routing keys; its queue goes to whichever receiver owns the shard, so
// a receiver that is down holds up only its own shards. Each item keeps the
// oldest timestamp of its records, so the age of the oldest queued data can
// be read from the head of a queue, also after a restart.
//
// Every change is one batch of the storage extension, which file_storage
// writes in one transaction: an item is never half added, half removed or
// in two queues after a crash.
package shardqueue

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/collector/extension/xextension/storage"
)

var (
	// ErrFull refuses an addition that would take a shard's queue over its
	// limit. Nothing of it is written, so the client can send it again
	// without a part being queued twice.
	ErrFull = errors.New("a shard's queue is full")
	// ErrFiledByOther refuses an addition split by another shard count than
	// the queued items: the caller refiles first.
	ErrFiledByOther = errors.New("the queued items are filed by another shard count")
	// ErrUnreadable is an item on disk that is not one this package wrote.
	ErrUnreadable = errors.New("a queued item cannot be read")
)

// Storage is what the queues need of a storage extension's client.
type Storage interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Batch(ctx context.Context, operations ...*storage.Operation) error
}

// Item is one queued part of a batch: its records as OTLP bytes, and the
// oldest timestamp among them, zero when none of them has one.
type Item struct {
	Oldest time.Time
	Data   []byte
}

// Split files one item's records by a shard count: the parts by shard.
type Split func(data []byte, shards int) (map[int]Item, error)

// Queues are one signal's shard queues. They are safe to share between
// goroutines; each shard has one sender, which alone calls Head and Remove
// for it.
type Queues struct {
	disk Storage
	// prefix starts every key, so signals can share one storage client.
	prefix string
	// limit is the most bytes a queue may hold before ErrFull. A queue
	// that is empty takes one item of any size, so no item is refused for
	// ever.
	limit int64

	lock sync.Mutex
	// filedBy is the shard count the queued items are split by; 0 before
	// the first item.
	filedBy int
	queues  []*queue
}

// queue is one shard's queue: items head to tail-1, and their bytes.
type queue struct {
	head, tail uint64
	bytes      int64
	// added has a value when items came since the sender last looked.
	added chan struct{}
}

// Open reads what the queues hold on disk under prefix.
func Open(ctx context.Context, disk Storage, prefix string, limit int64) (*Queues, error) {
	q := &Queues{disk: disk, prefix: prefix, limit: limit}
	filedBy, err := q.number(ctx, q.key("filed_by"))
	if err != nil {
		return nil, err
	}
	count, err := q.number(ctx, q.key("queues"))
	if err != nil {
		return nil, err
	}
	q.filedBy = int(filedBy)
	for shard := range int(count) {
		var read [3]uint64
		for i, name := range []string{"head", "tail", "bytes"} {
			if read[i], err = q.number(ctx, q.shardKey(shard, name)); err != nil {
				return nil, err
			}
		}
		q.queues = append(q.queues, &queue{head: read[0], tail: read[1], bytes: int64(read[2]), added: make(chan struct{}, 1)})
	}
	return q, nil
}

// FiledBy is the shard count the queued items are split by; 0 before the
// first item.
func (q *Queues) FiledBy() int {
	q.lock.Lock()
	defer q.lock.Unlock()
	return q.filedBy
}

// Add queues every part, each in its shard's queue, all or none: parts
// split by shards, which must be the count FiledBy gives, or any count
// before the first item.
func (q *Queues) Add(ctx context.Context, shards int, parts map[int]Item) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	if q.filedBy != 0 && q.filedBy != shards {
		return fmt.Errorf("%w: %d, not %d", ErrFiledByOther, q.filedBy, shards)
	}
	for shard, part := range parts {
		if shard < len(q.queues) {
			held := q.queues[shard]
			if held.head != held.tail && held.bytes+size(part) > q.limit {
				return fmt.Errorf("%w: shard %d holds %d bytes", ErrFull, shard, held.bytes)
			}
		}
	}
	q.grow(shards)
	changes := []*storage.Operation{
		storage.SetOperation(q.key("filed_by"), text(uint64(shards))),
		storage.SetOperation(q.key("queues"), text(uint64(len(q.queues)))),
	}
	moved := q.plan()
	for shard, part := range parts {
		changes = append(changes, moved.append(shard, part)...)
	}
	if err := q.disk.Batch(ctx, changes...); err != nil {
		return err
	}
	q.filedBy = shards
	moved.apply()
	return nil
}

// Added gives a channel that has a value when items came to a shard's
// queue since the last receive. A ring change may add items too.
func (q *Queues) Added(shard int) <-chan struct{} {
	q.lock.Lock()
	defer q.lock.Unlock()
	q.grow(shard + 1)
	return q.queues[shard].added
}

// Head gives the oldest item of a shard's queue, and false when the queue
// is empty.
func (q *Queues) Head(ctx context.Context, shard int) (Item, bool, error) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if shard >= len(q.queues) || q.queues[shard].head == q.queues[shard].tail {
		return Item{}, false, nil
	}
	raw, err := q.disk.Get(ctx, q.itemKey(shard, q.queues[shard].head))
	if err != nil {
		return Item{}, false, err
	}
	item, err := decode(raw)
	return item, true, err
}

// Remove takes the oldest item out of a shard's queue, once its owner has
// it. An empty queue stays as it is.
func (q *Queues) Remove(ctx context.Context, shard int) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	if shard >= len(q.queues) || q.queues[shard].head == q.queues[shard].tail {
		return nil
	}
	held := q.queues[shard]
	raw, err := q.disk.Get(ctx, q.itemKey(shard, held.head))
	if err != nil {
		return err
	}
	if err := q.disk.Batch(ctx,
		storage.DeleteOperation(q.itemKey(shard, held.head)),
		storage.SetOperation(q.shardKey(shard, "head"), text(held.head+1)),
		storage.SetOperation(q.shardKey(shard, "bytes"), text(uint64(held.bytes-int64(len(raw))))),
	); err != nil {
		return err
	}
	held.head++
	held.bytes -= int64(len(raw))
	return nil
}

// Refile files every queued item by a new shard count: each is split by
// split and its parts put at the end of their new shards' queues, in the
// order they were queued, ignoring the limit. Each item moves in one batch,
// so a crash leaves every item once, filed by one count or the other, and
// Refile run again finishes the job. An item that cannot be read or split
// is dropped; dropped counts them.
func (q *Queues) Refile(ctx context.Context, shards int, split Split) (dropped int, err error) {
	q.lock.Lock()
	defer q.lock.Unlock()
	q.grow(shards)
	if err := q.disk.Batch(ctx, storage.SetOperation(q.key("queues"), text(uint64(len(q.queues))))); err != nil {
		return 0, err
	}
	for shard := range len(q.queues) {
		held := q.queues[shard]
		for end := held.tail; held.head < end; {
			raw, err := q.disk.Get(ctx, q.itemKey(shard, held.head))
			if err != nil {
				return dropped, err
			}
			moved := q.plan()
			item, err := decode(raw)
			var parts map[int]Item
			if err == nil {
				parts, err = split(item.Data, shards)
			}
			if err != nil {
				dropped++
				parts = nil
			}
			changes := moved.take(shard, len(raw))
			for to, part := range parts {
				changes = append(changes, moved.append(to, part)...)
			}
			if err := q.disk.Batch(ctx, changes...); err != nil {
				return dropped, err
			}
			moved.apply()
		}
	}
	// Every queue at or above the new count is now empty.
	if err := q.disk.Batch(ctx,
		storage.SetOperation(q.key("filed_by"), text(uint64(shards))),
		storage.SetOperation(q.key("queues"), text(uint64(shards))),
	); err != nil {
		return dropped, err
	}
	q.filedBy = shards
	q.queues = q.queues[:shards]
	return dropped, nil
}

// grow makes queues up to count in memory. Add and Refile write the
// number of queues to disk with their next batch.
func (q *Queues) grow(count int) {
	for len(q.queues) < count {
		q.queues = append(q.queues, &queue{added: make(chan struct{}, 1)})
	}
}

// plan starts the changes of one batch, kept apart from the queues until
// the batch is on disk.
func (q *Queues) plan() *changes {
	return &changes{queues: q, heads: map[int]uint64{}, tails: map[int]uint64{}, bytes: map[int]int64{}}
}

// changes are new heads, tails and byte counts, by shard.
type changes struct {
	queues *Queues
	heads  map[int]uint64
	tails  map[int]uint64
	bytes  map[int]int64
}

func (c *changes) bytesOf(shard int) int64 {
	if bytes, ok := c.bytes[shard]; ok {
		return bytes
	}
	return c.queues.queues[shard].bytes
}

// append writes part at the end of a shard's queue, at most once per
// shard in one batch. It writes the head too, so a queue a refile to fewer
// shards left on disk starts afresh.
func (c *changes) append(shard int, part Item) []*storage.Operation {
	tail := c.queues.queues[shard].tail
	c.tails[shard] = tail + 1
	c.bytes[shard] = c.bytesOf(shard) + size(part)
	head := c.queues.queues[shard].head
	if moved, ok := c.heads[shard]; ok {
		head = moved
	}
	return []*storage.Operation{
		storage.SetOperation(c.queues.shardKey(shard, "head"), text(head)),
		storage.SetOperation(c.queues.itemKey(shard, tail), encode(part)),
		storage.SetOperation(c.queues.shardKey(shard, "tail"), text(tail+1)),
		storage.SetOperation(c.queues.shardKey(shard, "bytes"), text(uint64(c.bytes[shard]))),
	}
}

// take deletes the head of a shard's queue, an item of length bytes.
func (c *changes) take(shard, length int) []*storage.Operation {
	head := c.queues.queues[shard].head
	c.heads[shard] = head + 1
	c.bytes[shard] = c.bytesOf(shard) - int64(length)
	return []*storage.Operation{
		storage.DeleteOperation(c.queues.itemKey(shard, head)),
		storage.SetOperation(c.queues.shardKey(shard, "head"), text(head+1)),
		storage.SetOperation(c.queues.shardKey(shard, "bytes"), text(uint64(c.bytes[shard]))),
	}
}

// apply takes the changes into the queues, once they are on disk, and
// tells the senders of shards that got items.
func (c *changes) apply() {
	for shard, head := range c.heads {
		c.queues.queues[shard].head = head
	}
	for shard, bytes := range c.bytes {
		c.queues.queues[shard].bytes = bytes
	}
	for shard, tail := range c.tails {
		held := c.queues.queues[shard]
		held.tail = tail
		select {
		case held.added <- struct{}{}:
		default:
		}
	}
}

func (q *Queues) key(name string) string { return q.prefix + "/" + name }

func (q *Queues) shardKey(shard int, name string) string {
	return q.prefix + "/" + strconv.Itoa(shard) + "/" + name
}

func (q *Queues) itemKey(shard int, index uint64) string {
	return q.shardKey(shard, strconv.FormatUint(index, 10))
}

// number reads a whole number written by text; a missing key is 0.
func (q *Queues) number(ctx context.Context, key string) (uint64, error) {
	value, err := q.disk.Get(ctx, key)
	if err != nil || value == nil {
		return 0, err
	}
	parsed, err := strconv.ParseUint(string(value), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %s holds %q", ErrUnreadable, key, value)
	}
	return parsed, nil
}

func text(number uint64) []byte { return []byte(strconv.FormatUint(number, 10)) }

// An item on disk: a format byte, the oldest timestamp in nanoseconds
// since 1970 (0 for none), then the records.
const (
	format     = 1
	headerSize = 9
)

func size(item Item) int64 { return int64(headerSize + len(item.Data)) }

func encode(item Item) []byte {
	raw := make([]byte, headerSize, headerSize+len(item.Data))
	raw[0] = format
	if !item.Oldest.IsZero() {
		binary.BigEndian.PutUint64(raw[1:headerSize], uint64(item.Oldest.UnixNano()))
	}
	return append(raw, item.Data...)
}

func decode(raw []byte) (Item, error) {
	if len(raw) < headerSize || raw[0] != format {
		return Item{}, fmt.Errorf("%w: %d bytes", ErrUnreadable, len(raw))
	}
	var item Item
	if nanos := binary.BigEndian.Uint64(raw[1:headerSize]); nanos != 0 {
		item.Oldest = time.Unix(0, int64(nanos))
	}
	item.Data = raw[headerSize:]
	return item, nil
}
