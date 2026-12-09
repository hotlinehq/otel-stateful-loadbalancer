package ring_test

import (
	"strconv"
	"testing"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
)

// FuzzParseVersion sends made-up headers. A header is either refused or
// read as a positive number that writes back as the very same header, so
// two spellings never name one version.
func FuzzParseVersion(f *testing.F) {
	for _, seed := range []string{"1", "9", "0", "-1", "+1", " 1", "09", "18446744073709551616", ""} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, header string) {
		version, err := ring.ParseVersion(header)
		if err != nil {
			return
		}
		if version == 0 {
			t.Fatalf("%q read as version 0", header)
		}
		if back := strconv.FormatUint(uint64(version), 10); back != header {
			t.Fatalf("%q read as %d, which writes as %q", header, version, back)
		}
	})
}
