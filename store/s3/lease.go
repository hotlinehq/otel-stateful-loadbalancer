package s3

import (
	"context"
	"crypto/rand"
	"strconv"
	"strings"
	"time"
)

// The lease is the proposer role's object, two lines of text: the token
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
	// uncaught: it only renews and gives up one S3 object.
	go func() {
		defer lose()
		// The lease is given up, even when ctx has ended, before held ends.
		defer func() {
			release, done := context.WithTimeout(context.WithoutCancel(ctx), s.times.RetryPeriod)
			defer done()
			_, _ = s.put(release, s.leasePath, leaseBody("", renewals+1), "If-Match", etag)
		}()
		renew := time.NewTicker(s.times.RetryPeriod)
		defer renew.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-renew.C:
			}
			// A failed renewal ends the role at once: safety never rests on
			// the role, and the next try to take it is a retry period away.
			next, err := s.put(ctx, s.leasePath, leaseBody(token, renewals+1), "If-Match", etag)
			if err != nil || next == "" {
				return
			}
			etag, renewals = next, renewals+1
		}
	}()
	return held, nil
}

// takeLease tries every RetryPeriod until it writes the lease with token:
// when there is none, when it was given up, or when it has not changed
// for RoleDuration, timed on this process's own clock. Each write has a
// condition, so of two processes that try at once only one wins. It gives
// the ETag and the count of the lease it wrote.
func (s *Store) takeLease(ctx context.Context, token string) (string, uint64, error) {
	var seen string
	var seenAt time.Time
	for {
		if etag, renewals, taken := s.tryLease(ctx, token, &seen, &seenAt); taken {
			return etag, renewals, nil
		}
		select {
		case <-ctx.Done():
			return "", 0, ctx.Err()
		case <-time.After(s.times.RetryPeriod):
		}
	}
}

// tryLease reads the lease once and writes it with token if it may.
// seen and seenAt are the ETag last seen and when it was first seen.
func (s *Store) tryLease(ctx context.Context, token string, seen *string, seenAt *time.Time) (string, uint64, bool) {
	read, found, _, err := s.get(ctx, s.leasePath, "")
	if err != nil {
		return "", 0, false
	}
	holder, count, readable := parseLease(read.body)
	condition, value := "If-Match", read.etag
	switch {
	case !found:
		condition, value = "If-None-Match", "*"
	// A lease it cannot read counts as held by someone it cannot name.
	case readable && holder == "":
	case read.etag != *seen:
		*seen, *seenAt = read.etag, time.Now()
		return "", 0, false
	case time.Since(*seenAt) < s.times.RoleDuration:
		return "", 0, false
	}
	renewals := count + 1
	etag, err := s.put(ctx, s.leasePath, leaseBody(token, renewals), condition, value)
	return etag, renewals, err == nil && etag != ""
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
