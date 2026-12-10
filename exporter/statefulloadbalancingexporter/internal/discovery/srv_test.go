package discovery_test

import (
	"context"
	"net"
	"strings"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/discovery"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// DNS SRV service discovery (Peter, 2026-12-10, Q10): the receivers are
// the targets an SRV name lists, each held by its name and port, so a
// receiver that restarts at a new IP keeps its keys. Gone, failed and
// empty lookups work as for addresses.
var _ = Describe("DNS SRV service discovery", func() {
	var sut *srvSUT
	BeforeEach(func() { sut = forServiceName("_otlp._tcp.receivers.example") })

	It("wants each target and its port, in lower case and in order, and skips a target of a single dot", func() {
		sut.Lists("Receiver-1.Example.:4318", "receiver-0.example.:4319", ".:4318")
		sut.Follow()
		Eventually(sut.Wanted).Should(Equal([]string{"receiver-0.example:4319", "receiver-1.example:4318"}))
		Expect(sut.AskedFor()).To(Equal("_otlp._tcp.receivers.example"))
	})

	It("calls a target gone once the records no longer list it", func() {
		sut.Lists("receiver-0.example.:4318", "receiver-1.example.:4318")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(2))
		sut.Lists("receiver-0.example.:4318")
		Eventually(func() []string { return sut.Gone("receiver-0.example:4318", "receiver-1.example:4318") }).Should(Equal([]string{"receiver-1.example:4318"}))
	})

	It("keeps the last good list when a lookup fails, or lists no usable target", func() {
		sut.Lists("receiver-0.example.:4318")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(1))
		sut.FailsWith(errDNSDown)
		Eventually(sut.Failures).Should(ContainElement(errDNSDown.Error()))
		sut.Lists(".:4318")
		Eventually(sut.Failures).Should(ContainElement("the lookup found no receiver"))
		Expect(sut.Wanted()).To(Equal([]string{"receiver-0.example:4318"}))
	})
})

// A ring member read from the store is put in a URL only when it is a
// host name and a port, as an SRV lookup writes them.
var _ = DescribeTable("A ring member read from the store is an SRV target",
	func(name string, isTarget bool) { Expect(discovery.IsServiceTarget(name)).To(Equal(isTarget)) },
	Entry("a name and a port", "receiver-0.example:4318", true),
	Entry("one label", "localhost:4318", true),
	Entry("no port", "receiver-0.example", false),
	Entry("a port that is not a number", "receiver-0.example:otlp", false),
	Entry("port 0", "receiver-0.example:0", false),
	Entry("a path after the port", "receiver-0.example:4318/evil", false),
	Entry("a user name", "user@receiver-0.example:4318", false),
	Entry("upper case, which a lookup never writes", "Receiver-0.example:4318", false),
	Entry("a trailing dot, which a lookup takes off", "receiver-0.example.:4318", false),
	Entry("an empty label", "receiver-0..example:4318", false),
	Entry("a label starting with a dash", "-receiver.example:4318", false),
	Entry("a label longer than 63 characters", "a234567890123456789012345678901234567890123456789012345678901234.example:4318", false),
	Entry("an IP address and a port", "10.0.0.1:4318", true),
	Entry("an empty host", ":4318", false),
	Entry("a name longer than 253 characters", strings.Repeat("abcdefghi.", 26)+"a:4318", false),
)

// srvSUT is SRV discovery of one name, against a fake resolver.
type srvSUT struct {
	*followedSUT
	resolver *fakeServiceResolver
}

func forServiceName(name string) *srvSUT {
	resolver := &fakeServiceResolver{}
	return &srvSUT{followedSUT: forLookup(discovery.ServiceRecords(resolver, name)), resolver: resolver}
}

// Lists makes the name's records list these targets, each written
// target:port as a DNS answer writes them, with the dot at the end.
func (s *srvSUT) Lists(targets ...string) {
	records := make([]*net.SRV, 0, len(targets))
	for _, target := range targets {
		host, port, err := net.SplitHostPort(target)
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		number, err := net.LookupPort("tcp", port)
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		records = append(records, &net.SRV{Target: host, Port: uint16(number)})
	}
	s.resolver.set(records, nil)
}

func (s *srvSUT) FailsWith(err error) { s.resolver.set(nil, err) }

func (s *srvSUT) AskedFor() string { return s.resolver.asked() }

// fakeServiceResolver answers each SRV lookup with what the test set last.
type fakeServiceResolver struct {
	lock    sync.Mutex
	records []*net.SRV
	err     error
	name    string
}

func (f *fakeServiceResolver) set(records []*net.SRV, err error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.records, f.err = records, err
}

func (f *fakeServiceResolver) asked() string {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.name
}

func (f *fakeServiceResolver) LookupSRV(_ context.Context, service, proto, name string) (string, []*net.SRV, error) {
	Expect(service).To(BeEmpty())
	Expect(proto).To(BeEmpty())
	f.lock.Lock()
	defer f.lock.Unlock()
	f.name = name
	return name, f.records, f.err
}
