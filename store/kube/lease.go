package kube

import (
	"context"
	"time"
)

// The Lease holds the name of the process that holds the proposer role,
// empty once it was given up. Each write gives it a new revision, so
// others see the holder is alive by the revision changing, with no clock
// shared between processes, as the S3 and folder stores do (store
// decision 29; Peter, 2026-12-17).

// BecomeProposer waits until this process holds the role. The context it
// returns ends when the role is lost: another process wrote the Lease, or
// a renewal failed. Ending ctx gives the role up at once.
func (s *Store) BecomeProposer(ctx context.Context) (context.Context, error) {
	if s.identity == "" {
		return nil, ErrNoIdentity
	}
	revision, renewed, err := s.takeLease(ctx)
	if err != nil {
		return nil, err
	}
	// held ends only once the role is given up, so a caller that waits for
	// it knows the Lease is free.
	held, lose := context.WithCancel(context.WithoutCancel(ctx))
	// uncaught: it only renews and gives up one object.
	go func() {
		defer lose()
		// The Lease is given up, even when ctx has ended, before held ends.
		defer func() {
			release, done := context.WithTimeout(context.WithoutCancel(ctx), s.times.RetryPeriod)
			defer done()
			_, _ = s.role.Put(release, nil, revision)
		}()
		renew := time.NewTicker(s.times.RetryPeriod)
		defer renew.Stop()
		// renewed is when the last write that went through, the take or a
		// renewal, was sent: the Lease cannot have been written earlier
		// than that, so no other process can have started timing it
		// earlier either.
		for {
			select {
			case <-ctx.Done():
				return
			case <-renew.C:
			}
			// A failed renewal ends the role at once: safety never rests on
			// the role, and the next try to take it is a retry period away.
			// A slow one ends it too, a retry period before another process
			// could take the Lease, which leaves that period to give it up.
			sent := time.Now()
			next, err := s.renew(ctx, renewed.Add(s.times.Duration-s.times.RetryPeriod), revision)
			if err != nil {
				return
			}
			revision, renewed = next, sent
		}
	}()
	return held, nil
}

// renew writes the Lease again over the copy revision, giving up at
// deadline.
func (s *Store) renew(ctx context.Context, deadline time.Time, revision string) (string, error) {
	renewal, done := context.WithDeadline(ctx, deadline)
	defer done()
	return s.role.Put(renewal, []byte(s.identity), revision)
}

// takeLease tries every RetryPeriod until it writes the Lease with this
// process's name: when there is none, when it was given up, or when it
// has not changed for the Lease's Duration, timed on this process's own
// clock. Each write has a condition, so of two processes that try at
// once only one wins. It gives the revision it wrote and when that write
// was sent.
func (s *Store) takeLease(ctx context.Context) (string, time.Time, error) {
	var last lastSeen
	for {
		sent := time.Now()
		revision, taken, seen := s.tryLease(ctx, last)
		if taken {
			return revision, sent, nil
		}
		last = seen
		select {
		case <-ctx.Done():
			return "", time.Time{}, ctx.Err()
		case <-time.After(s.times.RetryPeriod):
		}
	}
}

// lastSeen is the Lease's revision as last read, and when this process
// first read it.
type lastSeen struct {
	revision string
	at       time.Time
}

// tryLease reads the Lease once and writes it with this process's name if
// it may. It gives what it saw, for the next try.
func (s *Store) tryLease(ctx context.Context, last lastSeen) (revision string, taken bool, seen lastSeen) {
	holder, read, err := s.role.Get(ctx)
	if err != nil {
		return "", false, last
	}
	switch {
	case read == "", len(holder) == 0:
	case read != last.revision:
		return "", false, lastSeen{revision: read, at: time.Now()}
	case time.Since(last.at) < s.times.Duration:
		return "", false, last
	}
	revision, err = s.role.Put(ctx, []byte(s.identity), read)
	return revision, err == nil, last
}
