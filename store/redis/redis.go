// Package redis is the Redis store for one Redis server: the state in one
// hash, written with compare-and-swap on the versions by a script Redis
// runs as one step; the proposer role in one key that expires; and every
// change told on one channel. All three are named after the exporter. It
// writes only to a Redis that puts each write in its append-only file on
// disk before it answers anyone, so a restart never loses a ring a sender
// already follows.
package redis

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	goredis "github.com/redis/go-redis/v9"
)

// ErrUnreadable refuses a state hash that does not hold a state: guessing
// a ring could give a key two owners.
var ErrUnreadable = errors.New("the store's Redis hash does not hold a state")

// ErrNotOnDisk refuses a write Redis may not keep across a restart, which
// would put the ring back on an older version while senders still use the
// newer one. Redis needs `appendonly yes` and `appendfsync always`.
var ErrNotOnDisk = errors.New("redis does not keep each write on disk before it answers; it needs appendonly yes and appendfsync always")

// errNoField is part of ErrUnreadable: the hash lacks one of the state's
// fields.
var errNoField = errors.New("a field of the state is missing")

// The hash's fields: the versions as decimal text, so the swap script
// compares them exactly, and the lists as JSON. swapScript names them too,
// as Lua cannot read Go's constants: change both together.
const (
	fieldCurrent       = "current"
	fieldNext          = "next"
	fieldReceivers     = "receivers"
	fieldNextReceivers = "next_receivers"
	fieldShards        = "shards"
	fieldNextShards    = "next_shards"
)

// swapScript writes the new state only if the stored versions are still
// the ones read, and tells the change on the channel. Redis runs a script
// with nothing in between. A missing hash holds versions 0.
const swapScript = `
local stored = redis.call('HMGET', KEYS[1], 'current', 'next')
if (stored[1] or '0') ~= ARGV[1] or (stored[2] or '0') ~= ARGV[2] then
  return 0
end
redis.call('HSET', KEYS[1], 'current', ARGV[3], 'next', ARGV[4], 'receivers', ARGV[5], 'next_receivers', ARGV[6], 'shards', ARGV[8], 'next_shards', ARGV[9])
redis.call('PUBLISH', ARGV[7], ARGV[3] .. '/' .. ARGV[4])
return 1
`

// renewScript extends the role only while this process's token holds it.
const renewScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
`

// releaseScript gives the role up only while this process's token holds it.
const releaseScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`

// RoleTimes are how the proposer role is held: how long the role's key
// lives without a renewal, and how often the holder renews it and other
// processes try to take it. A lost role only slows a ring change; the
// store's compare-and-swap, not the role, keeps two proposers from both
// writing.
type RoleTimes struct {
	Duration    time.Duration
	RetryPeriod time.Duration
}

// ErrRoleTimes refuses role times where the holder could not renew the
// role before its key ends.
var ErrRoleTimes = errors.New("the proposer role needs a duration of at least 1 millisecond and a retry period above 0 and shorter than it")

// readEvery is how often a watch reads the state even with no change told:
// Redis drops channel messages while a connection is down, and a failed
// read is tried again.
const readEvery = time.Second

// Store is one process's view of the state in one Redis server.
type Store struct {
	client goredis.UniversalClient
	// stateKey, roleKey and changes are named after the store, with braces
	// so a Redis Cluster keeps them on one server.
	stateKey string
	roleKey  string
	changes  string
	// swap, renew and release are the scripts above, run by their hash
	// once Redis has them.
	swap, renew, release *goredis.Script
	times                RoleTimes
}

// New gives the store named name, through client, holding the proposer
// role with times.
func New(client goredis.UniversalClient, name string, times RoleTimes) *Store {
	prefix := "{" + name + "}:"
	return &Store{
		client: client, stateKey: prefix + "state", roleKey: prefix + "proposer", changes: prefix + "changes",
		swap: goredis.NewScript(swapScript), renew: goredis.NewScript(renewScript), release: goredis.NewScript(releaseScript),
		times: times,
	}
}

// Read returns the state as stored now; no hash yet is the empty state,
// before the first ring.
func (s *Store) Read(ctx context.Context) (store.State, error) {
	fields, err := s.client.HGetAll(ctx, s.stateKey).Result()
	if err != nil || len(fields) == 0 {
		return store.State{}, err
	}
	var state store.State
	errs := []error{
		parseVersion(fields, fieldCurrent, &state.Current),
		parseVersion(fields, fieldNext, &state.Next),
		parseList(fields, fieldReceivers, &state.Receivers),
		parseList(fields, fieldNextReceivers, &state.NextReceivers),
		parseCount(fields, fieldShards, &state.Shards),
		parseCount(fields, fieldNextShards, &state.NextShards),
	}
	if err := errors.Join(errs...); err != nil {
		return store.State{}, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return state, nil
}

func parseVersion(fields map[string]string, name string, version *ring.Version) error {
	text, ok := fields[name]
	if !ok {
		return fmt.Errorf("%w: %s", errNoField, name)
	}
	parsed, err := strconv.ParseUint(text, 10, 64)
	*version = ring.Version(parsed)
	return err
}

// parseCount reads a shard count. A hash an older build wrote has none,
// which reads as 0: no shard count yet.
func parseCount(fields map[string]string, name string, count *int) error {
	text, ok := fields[name]
	if !ok {
		return nil
	}
	parsed, err := strconv.Atoi(text)
	*count = parsed
	return err
}

func parseList(fields map[string]string, name string, list *[]string) error {
	text, ok := fields[name]
	if !ok {
		return fmt.Errorf("%w: %s", errNoField, name)
	}
	return json.Unmarshal([]byte(text), list)
}

// Swap writes to only if the stored Current and Next are still from's, and
// only to a Redis that has each write on disk before any client can see it,
// so no sender acts on a ring a restart could lose.
func (s *Store) Swap(ctx context.Context, from, to store.State) error {
	receivers, err := json.Marshal(to.Receivers)
	nextReceivers, nextErr := json.Marshal(to.NextReceivers)
	if err := errors.Join(store.CheckStep(from, to), err, nextErr); err != nil {
		return err
	}
	if err := s.checkDisk(ctx); err != nil {
		return err
	}
	written, err := s.swap.Run(ctx, s.client, []string{s.stateKey},
		text(from.Current), text(from.Next), text(to.Current), text(to.Next),
		string(receivers), string(nextReceivers), s.changes,
		strconv.Itoa(to.Shards), strconv.Itoa(to.NextShards)).Int()
	if err == nil && written == 0 {
		return store.ErrConflict
	}
	return err
}

// checkDisk refuses a Redis that may answer, or tell a change, before the
// write is on disk. Only with appendfsync always does Redis write its
// append-only file to disk before it sends any reply or message; with the
// default, once a second, other senders could follow a ring a restart loses.
// It is asked before every write, as the setting can change while Redis
// runs.
func (s *Store) checkDisk(ctx context.Context) error {
	settings, err := s.client.ConfigGet(ctx, "append*").Result()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrNotOnDisk, err)
	}
	if settings["appendonly"] != "yes" || settings["appendfsync"] != "always" {
		return fmt.Errorf("%w: it has appendonly %q and appendfsync %q", ErrNotOnDisk, settings["appendonly"], settings["appendfsync"])
	}
	return nil
}

func text(version ring.Version) string { return strconv.FormatUint(uint64(version), 10) }

// Watch sends the state now, then the newest state after each change. The
// channel closes when ctx ends.
func (s *Store) Watch(ctx context.Context) (<-chan store.State, error) {
	// Listening starts before the first read, so no change falls between.
	listen := s.client.Subscribe(ctx, s.changes)
	if _, err := listen.Receive(ctx); err != nil {
		return nil, errors.Join(err, listen.Close())
	}
	state, err := s.Read(ctx)
	if err != nil {
		return nil, errors.Join(err, listen.Close())
	}
	watch := make(chan store.State, 1)
	watch <- state
	told := listen.Channel()
	// uncaught: it only reads the store and sends what it read.
	go func() {
		defer close(watch)
		defer func() { _ = listen.Close() }()
		every := time.NewTicker(readEvery)
		defer every.Stop()
		last := state
		for {
			select {
			case <-ctx.Done():
				return
			case <-told:
			case <-every.C:
			}
			// Each change is read fresh, so the newest state is sent even if
			// changes came faster than they were read. A failed read is
			// tried again at the next tick.
			state, err := s.Read(ctx)
			if err != nil || equal(state, last) {
				continue
			}
			last = state
			select {
			case <-watch:
			default:
			}
			watch <- state
		}
	}()
	return watch, nil
}

func equal(a, b store.State) bool {
	return a.Current == b.Current && a.Next == b.Next && a.Shards == b.Shards && a.NextShards == b.NextShards &&
		slices.Equal(a.Receivers, b.Receivers) && slices.Equal(a.NextReceivers, b.NextReceivers)
}

// BecomeProposer waits until this process holds the role. The context it
// returns ends when the role is lost: another process holds it, or a
// renewal failed. Ending ctx gives the role up at once.
func (s *Store) BecomeProposer(ctx context.Context) (context.Context, error) {
	// Redis keeps a key's time in whole milliseconds: a shorter role would
	// be renewed with 0, which ends the key at once.
	if s.times.RetryPeriod <= 0 || s.times.RetryPeriod >= s.times.Duration || s.times.Duration < time.Millisecond {
		return nil, fmt.Errorf("%w: retry period %s, duration %s", ErrRoleTimes, s.times.RetryPeriod, s.times.Duration)
	}
	token := rand.Text()
	for {
		taken, err := s.client.SetNX(ctx, s.roleKey, token, s.times.Duration).Result()
		if err == nil && taken {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(s.times.RetryPeriod):
		}
	}
	// held ends only once the role is given up, so a caller that waits for
	// it can close the client after.
	held, lose := context.WithCancel(context.WithoutCancel(ctx))
	// uncaught: it only renews and releases one Redis key.
	go func() {
		defer lose()
		// The role is given up, even when ctx has ended, before held ends.
		defer func() {
			release, done := context.WithTimeout(context.WithoutCancel(ctx), s.times.RetryPeriod)
			defer done()
			_ = s.release.Run(release, s.client, []string{s.roleKey}, token).Err()
		}()
		renew := time.NewTicker(s.times.RetryPeriod)
		defer renew.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-renew.C:
			}
			// A failed renewal ends the role at once: the next round of
			// bidding is one retry period away, and safety never rests on the role.
			renewed, err := s.renew.Run(ctx, s.client, []string{s.roleKey}, token, s.times.Duration.Milliseconds()).Int()
			if err != nil || renewed == 0 {
				return
			}
		}
	}()
	return held, nil
}
