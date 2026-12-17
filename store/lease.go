package store

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// The proposer role, held through a lease the same way in every store
// (store decision 32): one record names the process that holds the role,
// empty once it was given up. The holder renews it every RetryPeriod, and
// each write gives the record a new tag, so others see the holder is alive
// by the tag changing, with no clock shared between processes. Another
// process takes the role once the tag has not changed for the lease's
// Duration, timed on its own clock, or at once when the role was given up
// or never held. Each write is made only over the copy read, so of two
// processes that try at once only one wins. Safety never rests on the
// role: the state's own compare-and-swap keeps two proposers from both
// writing.

// Lease is what BecomeProposer needs of a store: the one record that names
// the role's holder.
type Lease interface {
	// Get reads the holder and the tag of the copy read. No record yet is
	// an empty tag, and no error. A record the store cannot read is a
	// holder that is not empty.
	Get(ctx context.Context) (holder []byte, tag string, err error)
	// Put writes holder only if the record's tag is still tag, or, with
	// tag empty, only if there is none. It gives the new tag, which must
	// be new at every write, even of the same holder. A write that lost
	// to another process's is ErrConflict.
	Put(ctx context.Context, holder []byte, tag string) (string, error)
}

// LeaseTimes are how the proposer role is held: how long the lease lasts
// unchanged before another process takes it, and how often the holder
// renews it and others look at it.
type LeaseTimes struct {
	Duration    time.Duration
	RetryPeriod time.Duration
}

// ErrLeaseTimes refuses lease times where the holder could not renew the
// lease before it ends.
var ErrLeaseTimes = errors.New("the lease's retry period must be above 0 and shorter than its duration")

// Check refuses times where the holder could not renew the lease before
// it ends: a retry period of 0 or less, or not shorter than the duration.
func (t LeaseTimes) Check() error {
	if t.RetryPeriod <= 0 || t.RetryPeriod >= t.Duration {
		return fmt.Errorf("%w: retry period %s, duration %s", ErrLeaseTimes, t.RetryPeriod, t.Duration)
	}
	return nil
}

// BecomeProposer waits until this process holds the role in lease, named
// holder. The context it returns ends when the role is lost: another
// process wrote the lease, or a renewal failed or came too late. Ending
// ctx gives the role up at once. While it waits, report, which must not
// be nil, is told when reads or writes of the lease start to fail, such
// as for a missing permission: once for each run of failures, until a
// try goes through (review Q2, Peter, 2026-12-17). A write lost to
// another process is how taking the role works, and is not told.
func BecomeProposer(ctx context.Context, lease Lease, holder []byte, times LeaseTimes, report func(error)) (context.Context, error) {
	if err := times.Check(); err != nil {
		return nil, err
	}
	tag, renewed, err := takeLease(ctx, lease, holder, times, report)
	if err != nil {
		return nil, err
	}
	// held ends only once the role is given up, so a caller that waits for
	// it knows the lease is free.
	held, lose := context.WithCancel(context.WithoutCancel(ctx))
	// uncaught: it only renews and gives up one record.
	go func() {
		defer lose()
		// The lease is given up, even when ctx has ended, before held ends.
		defer func() {
			release, done := context.WithTimeout(context.WithoutCancel(ctx), times.RetryPeriod)
			defer done()
			_, _ = lease.Put(release, nil, tag)
		}()
		renew := time.NewTicker(times.RetryPeriod)
		defer renew.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-renew.C:
			}
			// renewed is when the last write that went through, the take or
			// a renewal, was sent: the lease cannot have been written
			// earlier, so no other process can have started timing it
			// earlier either. A failed renewal ends the role at once: the
			// next try to take it is a retry period away. A slow one ends
			// it too, a retry period before another process could take the
			// lease, which leaves that period to give it up.
			sent := time.Now()
			next, err := renewLease(ctx, lease, holder, tag, renewed.Add(times.Duration-times.RetryPeriod))
			if err != nil {
				return
			}
			tag, renewed = next, sent
		}
	}()
	return held, nil
}

// renewLease writes the lease again over the copy tag, giving up at
// deadline.
func renewLease(ctx context.Context, lease Lease, holder []byte, tag string, deadline time.Time) (string, error) {
	renewal, done := context.WithDeadline(ctx, deadline)
	defer done()
	return lease.Put(renewal, holder, tag)
}

// takeLease tries every RetryPeriod until it writes the lease with holder,
// and gives the tag it wrote and when that write was sent. It tries
// nothing once ctx has ended: a store whose calls do not look at ctx would
// otherwise take a free role, then give it up at once, again and again.
func takeLease(ctx context.Context, lease Lease, holder []byte, times LeaseTimes, report func(error)) (string, time.Time, error) {
	var last lastSeen
	// failing is whether the last try failed, so a run of failures is told
	// once, however each reads: a service's answer may name its request.
	failing := false
	for {
		if err := ctx.Err(); err != nil {
			return "", time.Time{}, err
		}
		sent := time.Now()
		tag, taken, seen, err := tryLease(ctx, lease, holder, last, times.Duration)
		if taken {
			return tag, sent, nil
		}
		switch {
		// A try that went through, even to lose to another process, ends
		// a run of failures.
		case err == nil, errors.Is(err, ErrConflict):
			failing = false
		case !failing:
			report(err)
			failing = true
		}
		last = seen
		select {
		case <-ctx.Done():
		case <-time.After(times.RetryPeriod):
		}
	}
}

// lastSeen is the lease's tag as last read, and when this process first
// read it.
type lastSeen struct {
	tag string
	at  time.Time
}

// tryLease reads the lease once and writes it with holder if it may: when
// there is none, when the role was given up, or when the tag has not
// changed for duration. It gives what it saw, for the next try, and the
// failure of a read or write, which is tried again later.
func tryLease(ctx context.Context, lease Lease, holder []byte, last lastSeen, duration time.Duration) (tag string, taken bool, seen lastSeen, err error) {
	held, read, err := lease.Get(ctx)
	switch {
	case err != nil:
		return "", false, last, err
	case read == "", len(held) == 0:
	case read != last.tag:
		return "", false, lastSeen{tag: read, at: time.Now()}, nil
	case time.Since(last.at) < duration:
		return "", false, last, nil
	}
	tag, err = lease.Put(ctx, holder, read)
	return tag, err == nil, last, err
}
