package discovery_test

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/discovery"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// File service discovery (Peter, 2026-12-10, Q7 to Q9): a YAML list of
// addresses, read again each interval. An address taken out of the file
// is gone. The file must end with YAML's end marker, so a file read while
// half written keeps the last good list rather than drop receivers.
var _ = Describe("File service discovery", onFakeClock(), func() {
	var sut *fileSUT
	BeforeEach(func() { sut = forFile() })

	It("wants each address the file lists, in order", func() {
		sut.Writes("receivers:\n  - http://b:4318\n  - http://a:4318\n...\n")
		sut.Follow()
		Eventually(sut.Wanted).Should(Equal([]string{"http://a:4318", "http://b:4318"}))
	})

	It("calls an address taken out of the file gone", func() {
		sut.Writes("receivers: [http://a:4318, http://b:4318]\n...\n")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(2))
		sut.Writes("receivers: [http://a:4318]\n...\n")
		Eventually(func() []string { return sut.Gone("http://a:4318", "http://b:4318") }).Should(Equal([]string{"http://b:4318"}))
	})

	DescribeTable("keeps the last good list when the file cannot be used",
		func(content, failure string) {
			sut.Writes("receivers: [http://a:4318]\n...\n")
			sut.Follow()
			Eventually(sut.Wanted).Should(HaveLen(1))
			sut.Writes(content)
			Eventually(sut.Failures).Should(ContainElement(ContainSubstring(failure)))
			Expect(sut.Wanted()).To(Equal([]string{"http://a:4318"}))
		},
		Entry("cut off while written, without the end marker", "receivers:\n  - http://a:4318\n", "the file does not end with the YAML end marker"),
		Entry("not YAML", "receivers: [http://a\n...\n", "yaml"),
		Entry("a setting it does not know", "receiver: [http://a:4318]\n...\n", "field receiver not found"),
		Entry("an address the protocol cannot use", "receivers: [ftp://a]\n...\n", "an address the protocol cannot use"),
		Entry("no receivers", "receivers: []\n...\n", "the lookup found no receiver"),
	)

	It("keeps the last good list when the file is gone", func() {
		sut.Writes("receivers: [http://a:4318]\n...\n")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(1))
		sut.Removes()
		Eventually(sut.Failures).Should(ContainElement(ContainSubstring("no such file")))
		Expect(sut.Wanted()).To(Equal([]string{"http://a:4318"}))
	})
})

// fileSUT is file discovery of a file in a fresh folder, where only http
// addresses are usable.
type fileSUT struct {
	*followedSUT
	path string
}

func forFile() *fileSUT {
	path := filepath.Join(GinkgoT().TempDir(), "receivers.yaml")
	usable := func(address string) bool { return strings.HasPrefix(address, "http://") }
	return &fileSUT{followedSUT: forLookup(discovery.File(path, usable)), path: path}
}

// Writes replaces the file whole, as a tool that renames a new file over
// it would: the test is about what the file says, not how it is written.
func (s *fileSUT) Writes(content string) {
	next := s.path + ".next"
	Expect(os.WriteFile(next, []byte(content), 0o600)).WithOffset(1).To(Succeed())
	Expect(os.Rename(next, s.path)).WithOffset(1).To(Succeed())
}

func (s *fileSUT) Removes() { Expect(os.Remove(s.path)).WithOffset(1).To(Succeed()) }
