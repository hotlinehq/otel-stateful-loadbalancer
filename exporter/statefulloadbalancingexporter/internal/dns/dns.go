// Package dns is DNS service discovery: the receivers are the addresses
// one name resolves to, each with one port. A receiver the last good lookup
// no longer lists is gone, as a deleted pod is (Peter, 2026-12-10, Q1 and
// Q2 of DNS service discovery); a DNS change counts at the next lookup
// (Q4). A failed or empty lookup changes nothing, so a DNS outage never
// shrinks the ring.
package dns

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"time"

	"go.uber.org/zap"
)

// ErrNoAddress is a lookup that found the name but no address: the last
// good list stays.
var ErrNoAddress = errors.New("the name resolves to no address")

// resolver is the one call DNS discovery makes. *net.Resolver has it.
type resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// Receivers are the addresses of the last good lookup of one name, each
// written host:port, as Go joins them ([::1]:4318 for IPv6).
type Receivers struct {
	resolver resolver
	hostname string
	port     uint16
	timeout  time.Duration

	lock sync.RWMutex
	// listed is the last good lookup, in order; empty before the first.
	listed []string
}

// New gives the receivers of hostname on port. Each lookup is given up
// after timeout. Nothing is listed until the first good lookup.
func New(r resolver, hostname string, port uint16, timeout time.Duration) *Receivers {
	return &Receivers{resolver: r, hostname: hostname, port: port, timeout: timeout}
}

// LookUp resolves the name once. A good lookup becomes the list; on an
// error, or no address, the last good list stays.
func (r *Receivers) LookUp(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	addresses, err := r.resolver.LookupNetIP(ctx, "ip", r.hostname)
	if err != nil {
		return err
	}
	if len(addresses) == 0 {
		return ErrNoAddress
	}
	listed := make([]string, 0, len(addresses))
	for _, address := range addresses {
		// An IPv4 address written as IPv6 (::ffff:10.0.0.1) is the same
		// receiver as 10.0.0.1, and a zone names this machine's network
		// card, which a ring shared with other machines must not hold.
		host := address.Unmap().WithZone("")
		listed = append(listed, netip.AddrPortFrom(host, r.port).String())
	}
	slices.Sort(listed)
	r.lock.Lock()
	defer r.lock.Unlock()
	r.listed = slices.Compact(listed)
	return nil
}

// Follow looks up the name now and then every interval, until ctx ends.
// A failed lookup is logged; the next one tries again.
func (r *Receivers) Follow(ctx context.Context, interval time.Duration, logger *zap.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := r.LookUp(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("a DNS lookup of the receivers failed; the last good list stays",
				zap.String("hostname", r.hostname), zap.Error(err))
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

// IsAddress says whether name is one this discovery could list: an IP
// address and a port, written as LookUp writes it. A ring member comes
// from the store, which someone may edit by hand, so the sender checks it
// before it puts it in a URL.
func IsAddress(name string) bool {
	address, err := netip.ParseAddrPort(name)
	return err == nil && address.Addr().Zone() == "" && address.String() == name
}
