package s3

import (
	"context"
	"slices"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

// Watch sends the state now, then the newest state after each change. S3
// tells no one of a change, so it reads the state every ReadEvery, with
// If-None-Match on the ETag it last read: the service then answers 304,
// with no body, while nothing changed. A sender that has not seen a commit
// yet only gets 503 and retries, so this adds at most ReadEvery to the
// pause of a ring change. A write of this same process is read at once.
// The channel closes when ctx ends.
func (s *Store) Watch(ctx context.Context) (<-chan store.State, error) {
	state, etag, err := s.read(ctx)
	if err != nil {
		return nil, err
	}
	watch := make(chan store.State, 1)
	watch <- state
	// uncaught: it only reads the store and sends what it read.
	go func() {
		defer close(watch)
		every := time.NewTicker(s.times.ReadEvery)
		defer every.Stop()
		last := state
		for {
			select {
			case <-ctx.Done():
				return
			case <-every.C:
			case <-s.nextWrite():
			}
			// A failed read, or a state it cannot read, is tried again at
			// the next tick.
			read, found, changed, err := s.get(ctx, s.statePath, etag)
			if err != nil || !changed {
				continue
			}
			next := store.State{}
			if found {
				if next, err = parse(read.body); err != nil {
					continue
				}
			}
			etag = read.etag
			if equal(next, last) {
				continue
			}
			last = next
			// Only the newest state waits in the channel.
			select {
			case <-watch:
			default:
			}
			watch <- next
		}
	}()
	return watch, nil
}

func equal(a, b store.State) bool {
	return a.Current == b.Current && a.Next == b.Next && a.Shards == b.Shards && a.NextShards == b.NextShards &&
		slices.Equal(a.Receivers, b.Receivers) && slices.Equal(a.NextReceivers, b.NextReceivers)
}
