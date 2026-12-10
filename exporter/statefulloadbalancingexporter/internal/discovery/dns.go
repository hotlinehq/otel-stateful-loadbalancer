package discovery

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"time"
)

// addressResolver is the one call address lookups make. *net.Resolver has
// it.
type addressResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// Addresses looks up the addresses hostname resolves to, each named
// host:port with this port, as Go joins them ([::1]:4318 for IPv6). A
// lookup is given up after timeout.
func Addresses(r addressResolver, hostname string, port uint16, timeout time.Duration) Lookup {
	return func(ctx context.Context) ([]string, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		// IPv4 and IPv6 are looked up apart: asked for both at once, Go
		// gives the addresses of one kind when the other's query fails,
		// and its receivers would look gone while they run (code review).
		var listed []string
		for _, network := range []string{"ip4", "ip6"} {
			found, err := r.LookupNetIP(ctx, network, hostname)
			if err != nil && !noneOfThisKind(err) {
				return nil, err
			}
			for _, address := range found {
				listed = append(listed, write(address, port))
			}
		}
		return listed, nil
	}
}

// noneOfThisKind says the name has no address of the kind asked for: a
// name that does not exist, or one with addresses of the other kind only.
// Any other error, such as a timeout, is a failed lookup.
func noneOfThisKind(err error) bool {
	var dnsErr *net.DNSError
	var addressErr *net.AddrError
	return (errors.As(err, &dnsErr) && dnsErr.IsNotFound) || errors.As(err, &addressErr)
}

// IsAddress says whether name is one an address lookup could list: an IP
// address and a port, written as a lookup writes it. A ring member comes
// from the store, which someone may edit by hand, so the sender checks it
// before it puts it in a URL.
func IsAddress(name string) bool {
	address, err := netip.ParseAddrPort(name)
	return err == nil && write(address.Addr(), address.Port()) == name
}

// write gives a receiver's name: its address and port, as Go joins them.
// An IPv4 address written as IPv6 (::ffff:10.0.0.1) is the same receiver
// as 10.0.0.1, and a zone names this machine's network card, which a ring
// shared with other machines must not hold.
func write(address netip.Addr, port uint16) string {
	return netip.AddrPortFrom(address.Unmap().WithZone(""), port).String()
}
