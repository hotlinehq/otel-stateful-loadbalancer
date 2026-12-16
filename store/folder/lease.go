package folder

import (
	"context"
	"crypto/rand"
	"time"
)

// The proposer role is a chain of its own (requirements.md, Q5): each file
// holds the token of the process that holds the role, empty once it was
// given up. The holder renews by writing the next file every RetryPeriod,
// so others see it is alive by the newest number growing, with no clock
// shared between processes. Another process takes the role by writing the
// next file itself: once the newest number has not grown for the lease's
// Duration, timed on its own clock, or at once when it was given up. Of
// two that try at once, the chain lets one write.

// BecomeProposer waits until this process holds the role. The context it
// returns ends when the role is lost: another process wrote the chain, or
// a renewal failed. Ending ctx gives the role up at once.
func (s *Store) BecomeProposer(ctx context.Context) (context.Context, error) {
	token := []byte(rand.Text())
	n, err := s.takeRole(ctx, token)
	if err != nil {
		return nil, err
	}
	// held ends only once the role is given up, so a caller that waits for
	// it knows the role is free.
	held, lose := context.WithCancel(context.WithoutCancel(ctx))
	// uncaught: it only renews and gives up one chain.
	go func() {
		defer lose()
		// The role is given up, even when ctx has ended, before held ends.
		defer func() {
			release, done := context.WithTimeout(context.WithoutCancel(ctx), s.lease.RetryPeriod)
			defer done()
			_, _ = s.role.Append(release, n, nil)
		}()
		renew := time.NewTicker(s.lease.RetryPeriod)
		defer renew.Stop()
		// renewed is when the last renewal that went through was sent: the
		// role cannot have been taken earlier than a Duration after it.
		renewed := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case <-renew.C:
			}
			// A failed renewal ends the role at once: safety never rests on
			// the role, and the next try to take it is a retry period away.
			// A slow one ends it too, a retry period before another process
			// could take the role, which leaves that period to give it up.
			sent := time.Now()
			next, err := s.renew(ctx, renewed.Add(s.lease.Duration-s.lease.RetryPeriod), n, token)
			if err != nil {
				return
			}
			n, renewed = next, sent
		}
	}()
	return held, nil
}

// renew writes the role's next file after n, giving up at deadline, then
// cleans up the files behind it.
func (s *Store) renew(ctx context.Context, deadline time.Time, n uint64, token []byte) (uint64, error) {
	renewal, done := context.WithDeadline(ctx, deadline)
	defer done()
	next, err := s.role.Append(renewal, n, token)
	if err != nil {
		return 0, err
	}
	// The renewal is in; a failed cleanup only leaves old files for the
	// next.
	_ = s.role.Clean(renewal)
	return next, nil
}

// takeRole tries every RetryPeriod until it writes the role's chain with
// token, and gives the number it wrote. It tries nothing once ctx has
// ended: a folder's calls do not look at ctx, so a free role would
// otherwise be taken, then given up at once, again and again.
func (s *Store) takeRole(ctx context.Context, token []byte) (uint64, error) {
	var last lastSeen
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		n, taken, seen := s.tryRole(ctx, token, last)
		if taken {
			return n, nil
		}
		last = seen
		select {
		case <-ctx.Done():
		case <-time.After(s.lease.RetryPeriod):
		}
	}
}

// lastSeen is the role's newest number as last read, and when this process
// first read it.
type lastSeen struct {
	n  uint64
	at time.Time
}

// tryRole reads the role's chain once and writes it with token if it may:
// when there is no file, when the role was given up, or when the newest
// number has not grown for the lease's Duration. It gives what it saw, for
// the next try.
func (s *Store) tryRole(ctx context.Context, token []byte, last lastSeen) (uint64, bool, lastSeen) {
	n, holder, err := s.role.Read(ctx)
	switch {
	case err != nil:
		return 0, false, last
	case n == 0 || len(holder) == 0:
	case n != last.n:
		return 0, false, lastSeen{n: n, at: time.Now()}
	case time.Since(last.at) < s.lease.Duration:
		return 0, false, last
	}
	// Another process may write first (chain.ErrConflict), or the folder
	// may fail: either way, try again later.
	written, err := s.role.Append(ctx, n, token)
	return written, err == nil, last
}
