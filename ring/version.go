// Package ring maps a routing key to its one owner, and holds the version
// that names each ring (docs/spec.md). It uses only Go's standard library,
// so a stateful service can import it without the Collector or Kubernetes.
package ring

import (
	"errors"
	"fmt"
	"strconv"
)

// Version names one ring. It only goes up. Zero means no version.
type Version uint64

// ErrNotAVersion is returned for a header that is not a positive whole
// number. A receiver answers it with 400.
var ErrNotAVersion = errors.New("not a ring version: want a positive whole number")

// ParseVersion reads a version from a request header, which a sender wrote
// and is therefore untrusted. Only one spelling of each number is taken:
// digits with no sign, space or leading zero.
func ParseVersion(header string) (Version, error) {
	if header == "" || header[0] < '1' || header[0] > '9' {
		return 0, fmt.Errorf("%w: %q", ErrNotAVersion, header)
	}
	number, err := strconv.ParseUint(header, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %q", ErrNotAVersion, header)
	}
	return Version(number), nil
}
