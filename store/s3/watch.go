package s3

import (
	"context"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

// Watch sends the state now, then the newest state after each change. S3
// tells no one of a change, so it reads the state every readEvery, with
// If-None-Match on the ETag it last read: the service then answers 304,
// with no body, while nothing changed. A sender that has not seen a commit
// yet only gets 503 and retries, so this adds at most readEvery to the
// pause of a ring change. A write of this same process is read at once.
// The channel closes when ctx ends.
func (s *Store) Watch(ctx context.Context) (<-chan store.State, error) {
	// wrote is taken before each read, so a write of this process made
	// while the watch reads, or before it waits, still wakes it.
	wrote := s.nextWrite()
	state, etag, err := s.read(ctx)
	if err != nil {
		return nil, err
	}
	watch := make(chan store.State, 1)
	watch <- state
	// uncaught: it only reads the store and sends what it read.
	go func() {
		defer close(watch)
		every := time.NewTicker(s.readEvery)
		defer every.Stop()
		last := state
		for {
			select {
			case <-ctx.Done():
				return
			case <-every.C:
			case <-wrote:
			}
			// A failed read, or a state it cannot read, is tried again at
			// the next tick.
			wrote = s.nextWrite()
			read, err := s.objects.Get(ctx, s.statePath, etag)
			if err != nil || read.ETag == etag {
				continue
			}
			next := store.State{}
			if read.ETag != "" {
				if next, err = parse(read.Body); err != nil {
					continue
				}
			}
			etag = read.ETag
			if store.Equal(next, last) {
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
