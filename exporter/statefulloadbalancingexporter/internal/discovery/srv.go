package discovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// errUnlistableTarget refuses records that list a target the sender
// would refuse to reach, such as a name with an underscore or port 0: the
// ring would wait for it forever (code review).
var errUnlistableTarget = errors.New("the records list a target that is not a host name and a port above zero")

// serviceResolver is the one call SRV lookups make. *net.Resolver has it.
type serviceResolver interface {
	LookupSRV(ctx context.Context, service, proto, name string) (string, []*net.SRV, error)
}

// ServiceRecords looks up the SRV records of name, such as
// _otlp._tcp.receivers.internal. Each target is named by its host name and
// port, so a receiver that restarts at a new IP keeps its keys (Peter,
// 2026-12-10, Q10). A lookup is given up after timeout; one that lists a
// target IsServiceTarget refuses fails whole, and the last good list
// stays.
func ServiceRecords(r serviceResolver, name string, timeout time.Duration) Lookup {
	return func(ctx context.Context) ([]string, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		_, records, err := r.LookupSRV(ctx, "", "", name)
		if err != nil {
			return nil, err
		}
		var listed []string
		for _, record := range records {
			// A target of "." says the service is not offered there.
			host := strings.ToLower(strings.TrimSuffix(record.Target, "."))
			if host == "" {
				continue
			}
			target := net.JoinHostPort(host, strconv.Itoa(int(record.Port)))
			if !IsServiceTarget(target) {
				return nil, fmt.Errorf("%w: %q", errUnlistableTarget, target)
			}
			listed = append(listed, target)
		}
		return listed, nil
	}
}

// IsServiceTarget says whether name is one an SRV lookup could list: a
// host name in lower case, without the dot at the end, and a port above
// zero. A ring member comes from the store, which someone may edit by
// hand, so the sender checks it before it puts it in a URL.
func IsServiceTarget(name string) bool {
	host, port, err := net.SplitHostPort(name)
	if err != nil {
		return false
	}
	number, err := strconv.ParseUint(port, 10, 16)
	return err == nil && number > 0 && strconv.FormatUint(number, 10) == port && isHostName(host)
}

// isHostName says whether host is a DNS name of letters, digits and
// dashes in lower case, each label 1 to 63 long and not starting or ending
// with a dash, 253 long at most.
func isHostName(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range label {
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
				return false
			}
		}
	}
	return true
}
