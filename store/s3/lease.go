package s3

import (
	"context"
	"crypto/rand"
	"strconv"
	"strings"
	"time"
)

// The lease is the proposer role's file, two lines of text: the token
// of the process that holds the role, empty once it was given up, and a
// count of its writes. Each write counts up, so each one is a new body and
// a new ETag: others see the holder is alive by the ETag changing, with no
// clock shared between processes.

// BecomeProposer waits until this process holds the role. The context it
// returns ends when the role is lost: another process wrote the lease, or
// a renewal failed. Ending ctx gives the role up at once.
func (s *Store) BecomeProposer(ctx context.Context) (context.Context, error) {
	token := rand.Text()
	etag, renewals, err := s.takeLease(ctx, token)
	if err != nil {
		return nil, err
	}
	// held ends only once the role is given up, so a caller that waits for
	// it knows the lease is free.
	held, lose := context.WithCancel(context.WithoutCancel(ctx))
	// uncaught: it only renews and gives up one file.
	go func() {
		defer lose()
		// The lease is given up, even when ctx has ended, before held ends.
		defer func() {
			release, done := context.WithTimeout(context.WithoutCancel(ctx), s.lease.RetryPeriod)
			defer done()
			_, _ = s.objects.Put(release, s.leasePath, leaseBody("", renewals+1), etag)
		}()
		renew := time.NewTicker(s.lease.RetryPeriod)
		defer renew.Stop()
		// renewed is when the last renewal that went through was sent: the
		// lease cannot have been written later than that.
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
			// could take the lease, which leaves that period to give it up.
			sent := time.Now()
			next, err := s.renew(ctx, renewed.Add(s.lease.Duration-s.lease.RetryPeriod), leaseBody(token, renewals+1), etag)
			if err != nil || next == "" {
				return
			}
			etag, renewals, renewed = next, renewals+1, sent
		}
	}()
	return held, nil
}

// renew writes the lease with body over the copy etag, giving up at
// deadline.
func (s *Store) renew(ctx context.Context, deadline time.Time, body []byte, etag string) (string, error) {
	renewal, done := context.WithDeadline(ctx, deadline)
	defer done()
	return s.objects.Put(renewal, s.leasePath, body, etag)
}

// takeLease tries every RetryPeriod until it writes the lease with token:
// when there is none, when it was given up, or when it has not changed
// for the lease's Duration, timed on this process's own clock. Each write
// has a condition, so of two processes that try at once only one wins.
// It gives the ETag and the count of the lease it wrote.
func (s *Store) takeLease(ctx context.Context, token string) (string, uint64, error) {
	var last lastSeen
	for {
		etag, renewals, taken, seen := s.tryLease(ctx, token, last)
		if taken {
			return etag, renewals, nil
		}
		last = seen
		select {
		case <-ctx.Done():
			return "", 0, ctx.Err()
		case <-time.After(s.lease.RetryPeriod):
		}
	}
}

// lastSeen is the lease's ETag as last read, and when this process first
// read it.
type lastSeen struct {
	etag string
	at   time.Time
}

// tryLease reads the lease once and writes it with token if it may. It
// gives what it saw, for the next try.
func (s *Store) tryLease(ctx context.Context, token string, last lastSeen) (etag string, renewals uint64, taken bool, seen lastSeen) {
	read, err := s.objects.Get(ctx, s.leasePath, "")
	if err != nil {
		return "", 0, false, last
	}
	holder, count, readable := parseLease(read.Body)
	switch {
	case read.ETag == "":
	// A lease it cannot read counts as held by someone it cannot name.
	case readable && holder == "":
	case read.ETag != last.etag:
		return "", 0, false, lastSeen{etag: read.ETag, at: time.Now()}
	case time.Since(last.at) < s.lease.Duration:
		return "", 0, false, last
	}
	renewals = count + 1
	etag, err = s.objects.Put(ctx, s.leasePath, leaseBody(token, renewals), read.ETag)
	return etag, renewals, err == nil && etag != "", last
}

func leaseBody(holder string, renewals uint64) []byte {
	return []byte(holder + "\n" + strconv.FormatUint(renewals, 10) + "\n")
}

// parseLease reads the holder and the count of a lease's body; readable
// is false for anything else.
func parseLease(body []byte) (holder string, count uint64, readable bool) {
	lines := strings.Split(string(body), "\n")
	if len(lines) != 3 || lines[2] != "" {
		return "", 0, false
	}
	count, err := strconv.ParseUint(lines[1], 10, 64)
	return lines[0], count, err == nil
}
