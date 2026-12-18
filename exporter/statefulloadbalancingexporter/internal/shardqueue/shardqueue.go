// Package shardqueue keeps one queue on disk per shard of one signal's
// data (docs/decisions/exporter.md, decision 32). A shard is a fixed group
// of routing keys; its queue goes to whichever receiver owns the shard, so
// a receiver that is down holds up only its own shards. Each item keeps the
// oldest timestamp of its records, so the age of the oldest queued data can
// be read from the head of a queue, also after a restart.
//
// An item the owner took can be kept: it stays on disk, ahead of the
// items still to send, until it expires, so its sender can send it again
// to a new or restarted owner (decision 36). Positions number every item
// of a shard's queue, kept or still to send, and only go up.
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
	// refilingTo is the shard count a refile under way files by; 0 when
	// none is. While it is set the queues hold items filed by two counts.
	refilingTo int
	queues     []*queue
}

// queue is one shard's queue: kept items first to head-1, items still to
// send head to tail-1, and the bytes of both. During a refile, the items
// before end are still to be refiled; the ones from end on are filed by
// the new count already.
type queue struct {
	first, head, tail int64
	end               int64
	bytes             int64
	// replayedTo is what the shard's sender last finished a replay to.
	replayedTo string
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
	refilingTo, err := q.number(ctx, q.key("refiling_to"))
	if err != nil {
		return nil, err
	}
	q.filedBy, q.refilingTo = int(filedBy), int(refilingTo)
	for shard := range int(count) {
		var read [4]int64
		for i, name := range []string{"head", "tail", "bytes", "end"} {
			if read[i], err = q.number(ctx, q.shardKey(shard, name)); err != nil {
				return nil, err
			}
		}
		// Queues an older build wrote keep nothing: their first kept item
		// is the head.
		first, err := q.numberOr(ctx, q.shardKey(shard, "first"), read[0])
		if err != nil {
			return nil, err
		}
		replayedTo, err := disk.Get(ctx, q.shardKey(shard, "replayed_to"))
		if err != nil {
			return nil, err
		}
		q.queues = append(q.queues, &queue{
			first: first, head: read[0], tail: read[1], bytes: read[2], end: read[3],
			replayedTo: string(replayedTo), added: make(chan struct{}, 1),
		})
	}
	return q, nil
}

// Settled says whether every queued item is filed by shards, with no
// refile under way: if not, Refile by shards before sending by them.
func (q *Queues) Settled(shards int) bool {
	q.lock.Lock()
	defer q.lock.Unlock()
	return q.refilingTo == 0 && (q.filedBy == 0 || q.filedBy == shards)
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
// before the first item. Nothing is added while a refile is under way.
func (q *Queues) Add(ctx context.Context, shards int, parts map[int]Item) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	if q.refilingTo != 0 {
		return fmt.Errorf("%w: a refile to %d is under way", ErrFiledByOther, q.refilingTo)
	}
	if q.filedBy != 0 && q.filedBy != shards {
		return fmt.Errorf("%w: %d, not %d", ErrFiledByOther, q.filedBy, shards)
	}
	q.grow(shards)
	moved := q.plan()
	changes := []*storage.Operation{
		storage.SetOperation(q.key("filed_by"), text(int64(shards))),
		storage.SetOperation(q.key("queues"), text(int64(len(q.queues)))),
	}
	for shard, part := range parts {
		room, err := q.makeRoom(ctx, moved, shard, size(part))
		if err != nil {
			return err
		}
		changes = append(changes, room...)
	}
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

// makeRoom plans, in moved, deleting the oldest kept items of a shard
// until an item of length bytes fits under the limit. Items still to send
// are never deleted: if they alone leave no room, the addition is refused,
// unless there are none, as an empty queue takes one item of any size.
func (q *Queues) makeRoom(ctx context.Context, moved *changes, shard int, length int64) ([]*storage.Operation, error) {
	held := q.queues[shard]
	var deletes []*storage.Operation
	for moved.bytesOf(shard)+length > q.limit && moved.firstOf(shard) < held.head {
		raw, err := q.disk.Get(ctx, q.itemKey(shard, moved.firstOf(shard)))
		if err != nil {
			return nil, err
		}
		deletes = append(deletes, moved.deleteKept(shard, len(raw))...)
	}
	if held.head != held.tail && moved.bytesOf(shard)+length > q.limit {
		return nil, fmt.Errorf("%w: shard %d holds %d bytes", ErrFull, shard, moved.bytesOf(shard))
	}
	return deletes, nil
}

// Added gives a channel that has a value when items came to a shard's
// queue since the last receive, the same channel for the life of the
// queues. A ring change may add items too.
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
// it, and keeps none: items an earlier run kept are deleted first, so a
// sender that no longer keeps items frees their room. An empty queue stays
// as it is.
func (q *Queues) Remove(ctx context.Context, shard int) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	if shard >= len(q.queues) || q.queues[shard].head == q.queues[shard].tail {
		return nil
	}
	held := q.queues[shard]
	if _, err := q.deleteOldestKept(ctx, shard, held.head-held.first); err != nil {
		return err
	}
	raw, err := q.disk.Get(ctx, q.itemKey(shard, held.head))
	if err != nil {
		return err
	}
	moved := q.plan()
	if err := q.disk.Batch(ctx, moved.take(shard, len(raw))...); err != nil {
		return err
	}
	moved.apply()
	return nil
}

// Keep marks the item at the head of a shard's queue as taken by its
// owner at a time, and keeps it on disk until Expire deletes it. An empty
// queue stays as it is.
func (q *Queues) Keep(ctx context.Context, shard int, at time.Time) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	if shard >= len(q.queues) || q.queues[shard].head == q.queues[shard].tail {
		return nil
	}
	held := q.queues[shard]
	if err := q.disk.Batch(ctx,
		storage.SetOperation(q.keptAtKey(shard, held.head), text(at.UnixNano())),
		storage.SetOperation(q.shardKey(shard, "first"), text(held.first)),
		storage.SetOperation(q.shardKey(shard, "head"), text(held.head+1)),
	); err != nil {
		return err
	}
	held.head++
	return nil
}

// Positions gives where a shard's kept items start, and where the items
// still to send start: kept items are at oldestKept to head-1, the item
// to send next, as Head gives it, at head. A shard never queued has both
// at 0.
func (q *Queues) Positions(shard int) (oldestKept, head int64) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if shard >= len(q.queues) {
		return 0, 0
	}
	return q.queues[shard].first, q.queues[shard].head
}

// At gives the item at a position of a shard's queue, kept or still to
// send, and false when no item is there.
func (q *Queues) At(ctx context.Context, shard int, position int64) (Item, bool, error) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if shard >= len(q.queues) || position < q.queues[shard].first || position >= q.queues[shard].tail {
		return Item{}, false, nil
	}
	raw, err := q.disk.Get(ctx, q.itemKey(shard, position))
	if err != nil {
		return Item{}, false, err
	}
	item, err := decode(raw)
	return item, true, err
}

// Expire deletes a shard's kept items the owner took before a time,
// oldest first, and gives how many it deleted.
func (q *Queues) Expire(ctx context.Context, shard int, before time.Time) (int, error) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if shard >= len(q.queues) {
		return 0, nil
	}
	held := q.queues[shard]
	end := held.first
	for ; end < held.head; end++ {
		at, err := q.keptAt(ctx, shard, end)
		if err != nil {
			return 0, err
		}
		if !at.Before(before) {
			break
		}
	}
	return q.deleteOldestKept(ctx, shard, end-held.first)
}

// ReplayedTo gives what a shard's sender last finished a replay to, as
// SetReplayedTo saved it; "" before the first.
func (q *Queues) ReplayedTo(shard int) string {
	q.lock.Lock()
	defer q.lock.Unlock()
	if shard >= len(q.queues) {
		return ""
	}
	return q.queues[shard].replayedTo
}

// SetReplayedTo saves what a shard's sender finished a replay to.
func (q *Queues) SetReplayedTo(ctx context.Context, shard int, to string) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	count := max(len(q.queues), shard+1)
	if err := q.disk.Batch(ctx,
		storage.SetOperation(q.shardKey(shard, "replayed_to"), []byte(to)),
		storage.SetOperation(q.key("queues"), text(int64(count))),
	); err != nil {
		return err
	}
	q.grow(count)
	q.queues[shard].replayedTo = to
	return nil
}

// keptAt reads when the owner took the kept item at a position. An item
// with no such time, as a build that kept nothing took, counts as taken
// long ago, so it expires at once.
func (q *Queues) keptAt(ctx context.Context, shard int, position int64) (time.Time, error) {
	value, err := q.disk.Get(ctx, q.keptAtKey(shard, position))
	if err != nil || value == nil {
		return time.Time{}, err
	}
	nanos, err := strconv.ParseInt(string(value), 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: %s holds %q", ErrUnreadable, q.keptAtKey(shard, position), value)
	}
	return time.Unix(0, nanos), nil
}

// Refile files every queued item by a new shard count: each is split by
// split and its parts put at the end of their new shards' queues, in the
// order they were queued, ignoring the limit. It first marks on disk the
// count it files by and where each queue's items to refile end. Each item
// then moves in one batch, so a crash leaves every item once, and Refile
// run again by the same count goes on from where it stopped. Run by
// another count, it first finishes the stopped refile by that refile's own
// count, then refiles by the new one: a refile walks the queues by shard,
// not by age, so only queues that hold each key in one queue, in order,
// keep every key's older parts ahead of its newer ones. An item that
// cannot be read or split is dropped; dropped counts them. Kept items are
// deleted first, as they were delivered already (decision 41);
// deletedKept counts them.
func (q *Queues) Refile(ctx context.Context, shards int, split Split) (dropped, deletedKept int, err error) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if stopped := q.refilingTo; stopped != 0 && stopped != shards {
		if dropped, deletedKept, err = q.refile(ctx, stopped, split); err != nil {
			return dropped, deletedKept, err
		}
	}
	more, moreDeleted, err := q.refile(ctx, shards, split)
	return dropped + more, deletedKept + moreDeleted, err
}

// deleteAllKept deletes every kept item, for a refile.
func (q *Queues) deleteAllKept(ctx context.Context) (deletedKept int, err error) {
	for shard, held := range q.queues {
		deleted, err := q.deleteOldestKept(ctx, shard, held.head-held.first)
		deletedKept += deleted
		if err != nil {
			return deletedKept, err
		}
	}
	return deletedKept, nil
}

// deleteBatch is the most kept items one batch deletes, so many items
// cost few writes while each batch stays small.
const deleteBatch = 256

// deleteOldestKept deletes count of a shard's oldest kept items, in
// batches of deleteBatch, and gives how many it deleted.
func (q *Queues) deleteOldestKept(ctx context.Context, shard int, count int64) (int, error) {
	deleted := 0
	for left := count; left > 0; left -= deleteBatch {
		moved := q.plan()
		var deletes []*storage.Operation
		for range min(left, deleteBatch) {
			raw, err := q.disk.Get(ctx, q.itemKey(shard, moved.firstOf(shard)))
			if err != nil {
				return deleted, err
			}
			deletes = append(deletes, moved.deleteKept(shard, len(raw))...)
		}
		if err := q.disk.Batch(ctx, deletes...); err != nil {
			return deleted, err
		}
		moved.apply()
		deleted += int(min(left, deleteBatch))
	}
	return deleted, nil
}

// refile is Refile by one count, under the lock.
func (q *Queues) refile(ctx context.Context, shards int, split Split) (dropped, deletedKept int, err error) {
	if deletedKept, err = q.deleteAllKept(ctx); err != nil {
		return 0, deletedKept, err
	}
	q.grow(shards)
	if q.refilingTo != shards {
		mark := []*storage.Operation{
			storage.SetOperation(q.key("refiling_to"), text(int64(shards))),
			storage.SetOperation(q.key("queues"), text(int64(len(q.queues)))),
		}
		for shard, held := range q.queues {
			mark = append(mark, storage.SetOperation(q.shardKey(shard, "end"), text(held.tail)))
		}
		if err := q.disk.Batch(ctx, mark...); err != nil {
			return 0, deletedKept, err
		}
		q.refilingTo = shards
		for _, held := range q.queues {
			held.end = held.tail
		}
	}
	for shard := range len(q.queues) {
		held := q.queues[shard]
		for held.head < held.end {
			raw, err := q.disk.Get(ctx, q.itemKey(shard, held.head))
			if err != nil {
				return dropped, deletedKept, err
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
				return dropped, deletedKept, err
			}
			moved.apply()
		}
	}
	// Every queue at or above the new count is now empty. It is kept, so
	// its sender keeps the channel Added gave it when the shard comes back.
	done := []*storage.Operation{
		storage.SetOperation(q.key("filed_by"), text(int64(shards))),
		storage.SetOperation(q.key("queues"), text(int64(len(q.queues)))),
		storage.DeleteOperation(q.key("refiling_to")),
	}
	for shard := range q.queues {
		done = append(done, storage.DeleteOperation(q.shardKey(shard, "end")))
	}
	if err := q.disk.Batch(ctx, done...); err != nil {
		return dropped, deletedKept, err
	}
	q.filedBy, q.refilingTo = shards, 0
	return dropped, deletedKept, nil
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
	return &changes{queues: q, firsts: map[int]int64{}, heads: map[int]int64{}, tails: map[int]int64{}, bytes: map[int]int64{}}
}

// changes are new first kept items, heads, tails and byte counts, by
// shard.
type changes struct {
	queues *Queues
	firsts map[int]int64
	heads  map[int]int64
	tails  map[int]int64
	bytes  map[int]int64
}

func (c *changes) firstOf(shard int) int64 {
	if first, ok := c.firsts[shard]; ok {
		return first
	}
	return c.queues.queues[shard].first
}

func (c *changes) headOf(shard int) int64 {
	if head, ok := c.heads[shard]; ok {
		return head
	}
	return c.queues.queues[shard].head
}

// deleteKept deletes the oldest kept item of a shard, an item of length
// bytes.
func (c *changes) deleteKept(shard, length int) []*storage.Operation {
	first := c.firstOf(shard)
	c.firsts[shard] = first + 1
	c.bytes[shard] = c.bytesOf(shard) - int64(length)
	return []*storage.Operation{
		storage.DeleteOperation(c.queues.itemKey(shard, first)),
		storage.DeleteOperation(c.queues.keptAtKey(shard, first)),
		storage.SetOperation(c.queues.shardKey(shard, "first"), text(first+1)),
		storage.SetOperation(c.queues.shardKey(shard, "bytes"), text(c.bytes[shard])),
	}
}

func (c *changes) bytesOf(shard int) int64 {
	if bytes, ok := c.bytes[shard]; ok {
		return bytes
	}
	return c.queues.queues[shard].bytes
}

// append writes part at the end of a shard's queue, at most once per
// shard in one batch. It writes the head and the first kept item too, so
// a queue a refile to fewer shards left on disk starts afresh.
func (c *changes) append(shard int, part Item) []*storage.Operation {
	tail := c.queues.queues[shard].tail
	c.tails[shard] = tail + 1
	c.bytes[shard] = c.bytesOf(shard) + size(part)
	return []*storage.Operation{
		storage.SetOperation(c.queues.shardKey(shard, "first"), text(c.firstOf(shard))),
		storage.SetOperation(c.queues.shardKey(shard, "head"), text(c.headOf(shard))),
		storage.SetOperation(c.queues.itemKey(shard, tail), encode(part)),
		storage.SetOperation(c.queues.shardKey(shard, "tail"), text(tail+1)),
		storage.SetOperation(c.queues.shardKey(shard, "bytes"), text(c.bytes[shard])),
	}
}

// take deletes the head of a shard's queue, an item of length bytes, when
// nothing is kept.
func (c *changes) take(shard, length int) []*storage.Operation {
	head := c.queues.queues[shard].head
	c.firsts[shard] = head + 1
	c.heads[shard] = head + 1
	c.bytes[shard] = c.bytesOf(shard) - int64(length)
	return []*storage.Operation{
		storage.DeleteOperation(c.queues.itemKey(shard, head)),
		storage.SetOperation(c.queues.shardKey(shard, "first"), text(head+1)),
		storage.SetOperation(c.queues.shardKey(shard, "head"), text(head+1)),
		storage.SetOperation(c.queues.shardKey(shard, "bytes"), text(c.bytes[shard])),
	}
}

// apply takes the changes into the queues, once they are on disk, and
// tells the senders of shards that got items.
func (c *changes) apply() {
	for shard, first := range c.firsts {
		c.queues.queues[shard].first = first
	}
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

func (q *Queues) itemKey(shard int, index int64) string {
	return q.shardKey(shard, strconv.FormatInt(index, 10))
}

func (q *Queues) keptAtKey(shard int, index int64) string {
	return q.itemKey(shard, index) + "/kept_at"
}

// number reads a whole number written by text; a missing key is 0. No
// count or index is below 0, so one that is was not written here.
func (q *Queues) number(ctx context.Context, key string) (int64, error) {
	value, err := q.disk.Get(ctx, key)
	if err != nil || value == nil {
		return 0, err
	}
	parsed, err := strconv.ParseInt(string(value), 10, 64)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%w: %s holds %q", ErrUnreadable, key, value)
	}
	return parsed, nil
}

// numberOr reads a whole number as number does, or gives fallback when
// the key is missing.
func (q *Queues) numberOr(ctx context.Context, key string, fallback int64) (int64, error) {
	value, err := q.disk.Get(ctx, key)
	if err != nil || value == nil {
		return fallback, err
	}
	return q.number(ctx, key)
}

func text(number int64) []byte { return []byte(strconv.FormatInt(number, 10)) }

// An item on disk: a format byte, the oldest timestamp in nanoseconds
// since 1970 as a signed variable-length number (0 for none), then the
// records.
const format = 2

func size(item Item) int64 { return int64(len(encode(item))) }

func encode(item Item) []byte {
	var nanos int64
	if !item.Oldest.IsZero() {
		nanos = item.Oldest.UnixNano()
	}
	return append(binary.AppendVarint([]byte{format}, nanos), item.Data...)
}

func decode(raw []byte) (Item, error) {
	var nanos int64
	length := 0
	if len(raw) > 0 && raw[0] == format {
		nanos, length = binary.Varint(raw[1:])
	}
	if length <= 0 {
		return Item{}, fmt.Errorf("%w: %d bytes", ErrUnreadable, len(raw))
	}
	var item Item
	if nanos != 0 {
		item.Oldest = time.Unix(0, nanos)
	}
	item.Data = raw[1+length:]
	return item, nil
}
