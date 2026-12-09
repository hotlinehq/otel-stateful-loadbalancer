package ring_test

import (
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The ring version arrives in a request header from a sender, so it is
// untrusted: only a positive whole number is a version (work plan, ground
// rules). A table, since each row calls one function with a value.
var _ = Describe("Reading a ring version from a header", func() {
	DescribeTable("a positive whole number is a version",
		func(header string, want ring.Version) {
			Expect(ring.ParseVersion(header)).To(Equal(want))
		},
		Entry("one", "1", ring.Version(1)),
		Entry("a usual version", "9", ring.Version(9)),
		Entry("the largest version", "18446744073709551615", ring.Version(18446744073709551615)),
	)

	DescribeTable("anything else is refused",
		func(header string) {
			_, err := ring.ParseVersion(header)
			Expect(err).To(MatchError(ring.ErrNotAVersion))
		},
		Entry("empty", ""),
		Entry("zero, which means no version", "0"),
		Entry("negative", "-1"),
		Entry("with a plus sign", "+1"),
		Entry("with a space", " 1"),
		Entry("a fraction", "1.5"),
		Entry("a word", "nine"),
		Entry("past the largest version", "18446744073709551616"),
		Entry("leading zero, a second way to write one number", "09"),
	)
})
