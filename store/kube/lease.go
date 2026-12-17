package kube

import (
	"context"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

// The Lease holds the name of the process that holds the proposer role,
// empty once it was given up. Each write gives it a new resourceVersion,
// so others see the holder is alive by it changing, with no clock shared
// between processes, as the S3 and folder stores do (store decisions 29
// and 32; Peter, 2026-12-17).

// BecomeProposer waits until this process holds the role. The context it
// returns ends when the role is lost: another process wrote the Lease, or
// a renewal failed. Ending ctx gives the role up at once. report is told
// of a read or write of the lease that fails while it waits.
func (s *Store) BecomeProposer(ctx context.Context, report func(error)) (context.Context, error) {
	if s.identity == "" {
		return nil, ErrNoIdentity
	}
	return store.BecomeProposer(ctx, s.role, []byte(s.identity), s.times, report)
}
