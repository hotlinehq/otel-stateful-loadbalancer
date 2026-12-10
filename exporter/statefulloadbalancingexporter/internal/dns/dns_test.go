package dns_test

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/dns"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// DNS service discovery: the receivers are the addresses a name resolves
// to, and a receiver the last good lookup no longer lists is gone, as a
// deleted pod is (Peter, 2026-12-10, Q1 and Q2). A DNS change counts at
// the next lookup (Q4); a failed or empty lookup changes nothing.
var _ = Describe("DNS service discovery", func() {
	var sut *dnsSUT
	BeforeEach(func() { sut = forName("receivers.example") })

	It("wants each address the name resolves to, with the port, in order", func() {
		sut.Resolves("10.0.0.2", "10.0.0.1", "::1")
		sut.Follow()
		Eventually(sut.Wanted).Should(Equal([]string{"10.0.0.1:4318", "10.0.0.2:4318", "[::1]:4318"}))
		Expect(sut.AskedFor()).To(Equal("receivers.example"))
	})

	It("lists an address once, and an IPv4 address written as IPv6 as IPv4", func() {
		sut.Resolves("10.0.0.1", "::ffff:10.0.0.1", "10.0.0.1")
		sut.Follow()
		Eventually(sut.Wanted).Should(Equal([]string{"10.0.0.1:4318"}))
	})

	It("wants nobody and calls nobody gone before the first good lookup, so a restart waits", func() {
		sut.FailsWith(errDNSDown)
		sut.Follow()
		Eventually(sut.Failures).Should(ContainElement(errDNSDown.Error()))
		Expect(sut.Wanted()).To(BeEmpty())
		Expect(sut.Gone("10.0.0.1:4318")).To(BeEmpty())
	})

	It("calls a receiver gone once a lookup no longer lists it, and keeps one it still lists", func() {
		sut.Resolves("10.0.0.1", "10.0.0.2")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(2))
		sut.Resolves("10.0.0.1")
		Eventually(func() []string { return sut.Gone("10.0.0.1:4318", "10.0.0.2:4318") }).Should(Equal([]string{"10.0.0.2:4318"}))
	})

	It("keeps the last good list when a lookup fails, so a DNS outage never shrinks the ring", func() {
		sut.Resolves("10.0.0.1", "10.0.0.2")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(2))
		sut.FailsWith(errDNSDown)
		Eventually(sut.Failures).Should(ContainElement(errDNSDown.Error()))
		Expect(sut.Wanted()).To(Equal([]string{"10.0.0.1:4318", "10.0.0.2:4318"}))
		Expect(sut.Gone("10.0.0.1:4318", "10.0.0.2:4318")).To(BeEmpty())
	})

	It("keeps the last good list when a lookup finds no address", func() {
		sut.Resolves("10.0.0.1")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(1))
		sut.Resolves()
		Eventually(sut.Failures).Should(ContainElement("the name resolves to no address"))
		Expect(sut.Wanted()).To(Equal([]string{"10.0.0.1:4318"}))
	})

	It("gives up a lookup that takes longer than the timeout, keeping the last good list", func() {
		sut.Resolves("10.0.0.1")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(1))
		sut.NeverAnswers()
		Eventually(sut.Failures).Should(ContainElement(context.DeadlineExceeded.Error()))
		Expect(sut.Wanted()).To(Equal([]string{"10.0.0.1:4318"}))
	})

	It("keeps the last good list when only IPv4 or only IPv6 answers, as a dual stack name's other half would look gone", func() {
		sut.Resolves("10.0.0.1", "::1")
		sut.Follow()
		Eventually(sut.Wanted).Should(HaveLen(2))
		sut.FailsOnlyFor("ip6", errDNSDown)
		Eventually(sut.Failures).Should(ContainElement(errDNSDown.Error()))
		Expect(sut.Gone("10.0.0.1:4318", "[::1]:4318")).To(BeEmpty())
	})

	It("takes a name with no address of one kind, or none at all, as having none of that kind", func() {
		sut.Resolves("10.0.0.1")
		sut.FailsOnlyFor("ip6", &net.DNSError{Err: "no such host", IsNotFound: true})
		sut.Follow()
		Eventually(sut.Wanted).Should(Equal([]string{"10.0.0.1:4318"}))
		sut.Resolves("::1")
		sut.FailsOnlyFor("ip4", &net.AddrError{Err: "no suitable address found", Addr: "receivers.example"})
		Eventually(sut.Wanted).Should(Equal([]string{"[::1]:4318"}))
	})

	It("looks up again each interval, so a change in DNS shows", func() {
		sut.Resolves("10.0.0.1")
		sut.Follow()
		Eventually(sut.Wanted).Should(Equal([]string{"10.0.0.1:4318"}))
		sut.Resolves("10.0.0.1", "10.0.0.2")
		Eventually(sut.Wanted).Should(Equal([]string{"10.0.0.1:4318", "10.0.0.2:4318"}))
	})

	It("stops when told to", func() {
		sut.Resolves("10.0.0.1")
		sut.Follow()
		sut.StopFollowing()
		Expect(sut.Stopped()).To(BeTrue())
	})
})

// A ring member comes from the store, which someone may edit by hand: the
// sender puts only a plain IP address and port in a URL.
var _ = DescribeTable("A ring member read from the store is an address",
	func(name string, isAddress bool) { Expect(dns.IsAddress(name)).To(Equal(isAddress)) },
	Entry("IPv4 and a port", "10.0.0.1:4318", true),
	Entry("IPv6 and a port", "[::1]:4318", true),
	Entry("no port", "10.0.0.1", false),
	Entry("a host name", "receiver-0:4318", false),
	Entry("a path after the port", "10.0.0.1:4318/evil", false),
	Entry("a zone, which could carry a path", "[fe80::1%2fevil]:4318", false),
	Entry("IPv6 not written as Go writes it", "[0:0::1]:4318", false),
	Entry("IPv4 written as IPv6", "[::ffff:10.0.0.1]:4318", false),
)

var errDNSDown = errors.New("DNS is down")

// dnsSUT is DNS service discovery of one name on port 4318, against a
// fake resolver: no DNS server runs.
type dnsSUT struct {
	resolver  *fakeResolver
	receivers *dns.Receivers
	logs      *observer.ObservedLogs
	logger    *zap.Logger
	stop      context.CancelFunc
	done      chan struct{}
}

func forName(hostname string) *dnsSUT {
	core, logs := observer.New(zap.InfoLevel)
	resolver := &fakeResolver{}
	return &dnsSUT{
		resolver:  resolver,
		receivers: dns.NewReceivers(resolver, hostname, 4318, 20*time.Millisecond),
		logs:      logs, logger: zap.New(core),
	}
}

// Resolves makes the name resolve to these addresses, or to none, as a
// DNS server answers: IPv4 addresses to an ip4 lookup, IPv6 ones to ip6.
func (s *dnsSUT) Resolves(addresses ...string) {
	parsed := make([]netip.Addr, 0, len(addresses))
	for _, address := range addresses {
		parsed = append(parsed, netip.MustParseAddr(address))
	}
	s.resolver.set(parsed, nil, "", false)
}

// FailsWith makes every lookup fail.
func (s *dnsSUT) FailsWith(err error) { s.resolver.set(nil, err, "", false) }

// FailsOnlyFor makes the lookups of one kind, ip4 or ip6, fail, keeping
// the other kind's addresses.
func (s *dnsSUT) FailsOnlyFor(network string, err error) {
	s.resolver.set(s.resolver.listed(), err, network, false)
}

// NeverAnswers makes each lookup wait until it is given up.
func (s *dnsSUT) NeverAnswers() { s.resolver.set(nil, nil, "", true) }

func (s *dnsSUT) Wanted() []string { return s.receivers.Wanted() }

func (s *dnsSUT) Gone(names ...string) []string {
	gone, err := s.receivers.Gone(context.Background(), names)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return gone
}

// AskedFor is the name the last lookup asked for.
func (s *dnsSUT) AskedFor() string { return s.resolver.asked() }

// Follow looks up every 5 milliseconds until StopFollowing, or the end of
// the test.
func (s *dnsSUT) Follow() {
	run, stop := context.WithCancel(context.Background())
	s.stop, s.done = stop, make(chan struct{})
	go func() {
		defer close(s.done)
		s.receivers.Follow(run, 5*time.Millisecond, s.logger)
	}()
	DeferCleanup(s.StopFollowing)
}

// StopFollowing ends Follow and waits until it has returned.
func (s *dnsSUT) StopFollowing() {
	s.stop()
	<-s.done
}

// Stopped says Follow has returned.
func (s *dnsSUT) Stopped() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// Failures lists the error of each failed lookup that was logged.
func (s *dnsSUT) Failures() []string {
	var failures []string
	for _, entry := range s.logs.FilterMessage("a DNS lookup of the receivers failed; the last good list stays").All() {
		failures = append(failures, entry.ContextMap()["error"].(string))
	}
	return failures
}

// fakeResolver answers each lookup with what the test set last.
type fakeResolver struct {
	lock      sync.Mutex
	addresses []netip.Addr
	err       error
	// failing is the one kind, ip4 or ip6, whose lookups fail with err;
	// "" fails both.
	failing string
	hang    bool
	host    string
}

func (f *fakeResolver) set(addresses []netip.Addr, err error, failing string, hang bool) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.addresses, f.err, f.failing, f.hang = addresses, err, failing, hang
}

func (f *fakeResolver) listed() []netip.Addr {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.addresses
}

func (f *fakeResolver) asked() string {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.host
}

func (f *fakeResolver) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	f.lock.Lock()
	f.host = host
	addresses, err, failing, hang := f.addresses, f.err, f.failing, f.hang
	f.lock.Unlock()
	if hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err != nil && (failing == "" || failing == network) {
		return nil, err
	}
	var ofThisKind []netip.Addr
	for _, address := range addresses {
		if (network == "ip4") == address.Unmap().Is4() {
			ofThisKind = append(ofThisKind, address)
		}
	}
	return ofThisKind, nil
}
