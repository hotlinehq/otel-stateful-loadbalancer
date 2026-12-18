package statefulloadbalancingexporter

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/shardqueue"
	"github.com/hotlinehq/otel-stateful-loadbalancer/proposer"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.uber.org/zap"
)

// unknownToken is the start token a sender names before it knows the
// owner's: no guard's token equals it, so the guard names its own in the
// answer (decision 38).
const unknownToken = "0"

// keepsParts says whether delivered parts are kept for a retention, which
// turns on the probe calls, the start token on data calls and the replays
// (decision 37).
func (e *ringExporter) keepsParts() bool { return e.config.Queue.Retention > 0 }

// replayCursor is where a shard's replay under way stands: the owner and
// start token it goes to, as replayTarget writes them, and the position of
// the kept part to send next.
type replayCursor struct {
	target string
	next   int64
}

// replayTarget writes an owner and its start token as one value, saved per
// shard once a replay to them is done. It is only compared, never read
// back: a line break is in neither an address nor a token.
func replayTarget(owner, token string) string { return owner + "\n" + token }

// replayNext sends a shard's next kept part to its owner, marked as a
// replay, oldest first from the oldest kept part; once none is left it
// saves the owner and token as replayed to, and new parts go out again
// (decision 36). A replay to another owner or token starts again from the
// oldest kept part. Parts deleted meanwhile, by the retention or for room,
// are skipped. target is replayTarget(owner, token), which the caller
// already compared with the saved one. stepped says the replay went one
// step on.
func (e *ringExporter) replayNext(ctx context.Context, l lane, shard int, cursor *replayCursor, target, owner string, version ring.Version, token string) (stepped bool, err error) {
	oldestKept, head := l.queues().Positions(shard)
	if cursor.target != target {
		*cursor = replayCursor{target: target, next: oldestKept}
	}
	cursor.next = max(cursor.next, oldestKept)
	if cursor.next >= head {
		err := l.queues().SetReplayedTo(ctx, shard, target)
		return err == nil, err
	}
	item, ok, err := l.queues().At(ctx, shard, cursor.next)
	if ok && err == nil {
		err = l.deliver(ctx, item.Data, owner, version, token, callReplay)
	}
	if errors.Is(err, shardqueue.ErrUnreadable) {
		e.settings.Logger.Warn("skipped a kept part that cannot be read", zap.String("signal", l.name()), zap.Int("shard", shard), zap.Error(err))
		err = nil
	}
	if err != nil {
		return false, err
	}
	cursor.next++
	return true, nil
}

// learnTokens sends each owner of a shard a probe call every 2 seconds,
// and at each change of the ring in use, naming the start token this
// sender knows for it, or unknownToken before the first answer, and keeps
// the token each answer names (decision 36). So a sender with nothing new
// to send still learns that an owner restarted, and replays to it.
func (e *ringExporter) learnTokens(run context.Context, sender transport) {
	defer e.running.Done()
	ticker := time.NewTicker(proposer.Interval)
	defer ticker.Stop()
	for {
		e.ringLock.RLock()
		owners, shards, known, ringChanged := e.owners, e.shards, e.tokens, e.ringChanged
		e.ringLock.RUnlock()
		e.setTokens(probeOwners(run, sender, shardOwners(owners, shards), known))
		select {
		case <-run.Done():
			return
		case <-ticker.C:
		case <-ringChanged:
		}
	}
}

// shardOwners lists the owners of a ring's shards, each once.
func shardOwners(owners ring.Ring, shards int) []string {
	var found []string
	for shard := range shards {
		if owner := owners.ShardOwner(shard); !slices.Contains(found, owner) {
			found = append(found, owner)
		}
	}
	return found
}

// probeOwners probes each owner at once and gives the token each named,
// the one it knew for an owner that did not answer, and none for an owner
// that never answered.
func probeOwners(ctx context.Context, sender transport, owners []string, known map[string]string) map[string]string {
	var lock sync.Mutex
	var probes sync.WaitGroup
	// An owner that does not answer keeps the token known for it.
	learned := map[string]string{}
	for _, owner := range owners {
		if token, ok := known[owner]; ok {
			learned[owner] = token
		}
	}
	for _, owner := range owners {
		ask := cmp.Or(known[owner], unknownToken)
		probes.Add(1)
		// uncaught: it only sends a probe call, as the proposer does with
		// no catcher.
		go func() {
			defer probes.Done()
			named, err := sender.probe(ctx, owner, ask)
			// A ring guard names its token to every call that named one,
			// so an answer that names none came from something else, such
			// as a proxy in front of the owner, and says nothing of it.
			if err != nil || named == "" {
				return
			}
			lock.Lock()
			defer lock.Unlock()
			learned[owner] = named
		}()
	}
	probes.Wait()
	return learned
}

// setTokens keeps the tokens learned, and wakes the senders when one is
// new.
func (e *ringExporter) setTokens(learned map[string]string) {
	e.ringLock.Lock()
	defer e.ringLock.Unlock()
	if maps.Equal(learned, e.tokens) {
		return
	}
	e.tokens = learned
	close(e.changed)
	e.changed = make(chan struct{})
}

// expire deletes, every 2 seconds, the kept parts their owner took longer
// than the retention ago.
func (e *ringExporter) expire(run context.Context) {
	defer e.running.Done()
	ticker := time.NewTicker(proposer.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-run.Done():
			return
		case <-ticker.C:
		}
		e.ringLock.RLock()
		shards := e.shards
		e.ringLock.RUnlock()
		before := time.Now().Add(-e.config.Queue.Retention)
		for _, l := range e.lanes {
			for shard := range shards {
				if _, err := l.queues().Expire(run, shard, before); err != nil && run.Err() == nil {
					e.settings.Logger.Warn("cannot delete kept parts; they stay until the next try", zap.String("signal", l.name()), zap.Int("shard", shard), zap.Error(err))
				}
			}
		}
	}
}
