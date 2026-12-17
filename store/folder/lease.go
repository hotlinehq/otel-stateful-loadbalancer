package folder

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder/chain"
)

// The proposer role is a chain of its own (requirements.md, Q5): each file
// holds the token of the process that holds the role, empty once it was
// given up. Each write is the chain's next file, so others see the holder
// is alive by the newest number growing, with no clock shared between
// processes; of two that write at once, the chain lets one (store
// decision 32).

// BecomeProposer waits until this process holds the role. The context it
// returns ends when the role is lost: another process wrote the chain, or
// a renewal failed. Ending ctx gives the role up at once. report is told
// of a read or write of the lease that fails while it waits.
func (s *Store) BecomeProposer(ctx context.Context, report func(error)) (context.Context, error) {
	return store.BecomeProposer(ctx, roleChain{role: s.role}, []byte(rand.Text()), s.lease, report)
}

// roleChain is the role's chain as store.BecomeProposer reads and writes
// it, the newest file's number as the tag.
type roleChain struct {
	role *chain.Chain
}

func (r roleChain) Get(ctx context.Context) (holder []byte, tag string, err error) {
	n, holder, err := r.role.Read(ctx)
	if err != nil || n == 0 {
		return nil, "", err
	}
	return holder, strconv.FormatUint(n, 10), nil
}

// Put writes the chain's next file after the one tag names, then cleans up
// the files behind it; a failed cleanup only leaves old files for the
// next.
func (r roleChain) Put(ctx context.Context, holder []byte, tag string) (string, error) {
	// No tag, no file yet: the chain starts after 0.
	after, _ := strconv.ParseUint(tag, 10, 64)
	next, err := r.role.Append(ctx, after, holder)
	if errors.Is(err, chain.ErrConflict) {
		// Another process wrote the next file first.
		return "", fmt.Errorf("%w: %w", store.ErrConflict, err)
	}
	if err != nil {
		return "", err
	}
	_ = r.role.Clean(ctx)
	return strconv.FormatUint(next, 10), nil
}
