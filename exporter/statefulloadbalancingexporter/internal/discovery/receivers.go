// Package discovery is the service discovery that a lookup feeds: DNS
// addresses, DNS SRV records, or a file. Each lookup gives the receivers'
// names; the last good lookup is the list. A receiver the last good lookup
// no longer lists is gone, as a deleted pod is (Peter, 2026-12-10: DNS
// service discovery Q1 and Q2, file Q7); a change counts at the next
// lookup (Q4). A failed or empty lookup changes nothing, so an outage
// never shrinks the ring.
package discovery

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"go.uber.org/zap"
)

// errEmptyLookup is a lookup that worked but found no receiver: the last
// good list stays.
var errEmptyLookup = errors.New("the lookup found no receiver")

// Lookup gives the names of the receivers there are now. An error keeps
// the last good list.
type Lookup func(ctx context.Context) ([]string, error)

// Receivers are the names of the last good lookup.
type Receivers struct {
	lookup  Lookup
	timeout time.Duration

	lock sync.RWMutex
	// listed is the last good lookup, in order; empty before the first.
	listed []string
}

// New gives the receivers lookup finds. Each lookup is given up after
// timeout. Nothing is listed until the first good lookup.
func New(lookup Lookup, timeout time.Duration) *Receivers {
	return &Receivers{lookup: lookup, timeout: timeout}
}

// lookUp runs the lookup once. A good lookup becomes the list; on an
// error, or no receiver, the last good list stays.
func (r *Receivers) lookUp(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	listed, err := r.lookup(ctx)
	if err != nil {
		return err
	}
	if len(listed) == 0 {
		return errEmptyLookup
	}
	listed = slices.Clone(listed)
	slices.Sort(listed)
	r.lock.Lock()
	defer r.lock.Unlock()
	r.listed = slices.Compact(listed)
	return nil
}

// Follow looks up now and then every interval, until ctx ends. A failed
// lookup is logged; the next one tries again.
func (r *Receivers) Follow(ctx context.Context, interval time.Duration, logger *zap.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := r.lookUp(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("a lookup of the receivers failed; the last good list stays", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Wanted lists the receivers of the last good lookup, in order.
func (r *Receivers) Wanted() []string {
	r.lock.RLock()
	defer r.lock.RUnlock()
	return slices.Clone(r.listed)
}

// Gone returns those of names the last good lookup does not list. Before
// the first good lookup none is gone: nothing is known yet.
func (r *Receivers) Gone(_ context.Context, names []string) ([]string, error) {
	r.lock.RLock()
	defer r.lock.RUnlock()
	if len(r.listed) == 0 {
		return nil, nil
	}
	var gone []string
	for _, name := range names {
		if !slices.Contains(r.listed, name) {
			gone = append(gone, name)
		}
	}
	return gone, nil
}
