package statefulloadbalancingexporter_test

import (
	"encoding/json"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter with DNS receivers (Peter, 2026-12-10, DNS service
// discovery Q1 to Q4): the ring holds each address the name resolves to,
// and a member the last good lookup no longer lists is gone. The name is
// an IP address, which Go resolves to itself without asking any DNS
// server; the lookups themselves are tested against a fake resolver in
// internal/discovery.
var _ = Describe("The exporter with DNS receivers", func() {
	for _, protocol := range []string{"http", "grpc"} {
		Context("over "+protocol, func() {
			It("writes the first ring of the name's addresses, and sends each key there", func() {
				sut := forExporterByDNS(protocol)
				Eventually(sut.RingInUse).WithTimeout(ringChange).Should(Equal(ring.Version(1)))
				Expect(sut.RingMembers()).To(Equal([]string{sut.ListedAddress()}))
				sut.Send(letters()...)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
			})

			It("takes ring members DNS does not list off the ring, though they never answered, and puts none in a URL that is not an address", func() {
				sut := forExporterByDNS(protocol, "127.0.0.1:1", "receiver-0:4318/evil")
				Eventually(sut.RingInUse).WithTimeout(ringChange).Should(Equal(ring.Version(2)))
				Expect(sut.RingMembers()).To(Equal([]string{sut.ListedAddress()}))
				sut.Send(letters()...)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
			})
		})
	}
})

// The exporter with file receivers (Peter, 2026-12-10, Q7 to Q9): the
// ring holds each address the file lists, as static does, and one the
// file no longer lists is gone.
var _ = Describe("The exporter with file receivers", func() {
	for _, protocol := range []string{"http", "grpc"} {
		Context("over "+protocol, func() {
			It("writes the first ring of the file's addresses, and sends each key there", func() {
				sut := forExporterByFile(protocol)
				Eventually(sut.RingInUse).WithTimeout(ringChange).Should(Equal(ring.Version(1)))
				Expect(sut.RingMembers()).To(Equal([]string{sut.receivers[0].address}))
				sut.Send(letters()...)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
			})

			It("takes ring members the file does not list off the ring, though they never answered", func() {
				sut := forExporterByFile(protocol, "http://127.0.0.1:1", "127.0.0.1:1")
				Eventually(sut.RingInUse).WithTimeout(ringChange).Should(Equal(ring.Version(2)))
				Expect(sut.RingMembers()).To(Equal([]string{sut.receivers[0].address}))
			})
		})
	}
})

// The exporter with DNS SRV receivers (Peter, 2026-12-10, Q10): the ring
// holds each target's name and port. Without a DNS server no lookup
// succeeds here, so these tests check what holds until one does; the
// lookups are tested against a fake resolver in internal/discovery.
var _ = Describe("The exporter with DNS SRV receivers", func() {
	It("keeps every ring member while no lookup has succeeded, and logs each failed lookup", func() {
		sut := forExporterBySRV("localhost:1", "receiver-0:4318/evil")
		Eventually(sut.Logged).Should(ContainElement("a lookup of the receivers failed; the last good list stays"))
		Consistently(sut.RingInUse, "300ms").Should(Equal(ring.Version(1)))
	})
})

// forExporterByDNS runs a traces exporter whose receivers are the
// addresses of a name, with one fake receiver at that name's address. The
// ring kept on disk starts as version 1 of stored, when given.
func forExporterByDNS(protocol string, stored ...string) *exporterSUT {
	return forExporterFoundBy(protocol, stored, func(s *exporterSUT, c *statefulloadbalancingexporter.Config) {
		host, port := s.hostAndPort()
		c.Receivers.DNS = &statefulloadbalancingexporter.DNSReceiversConfig{
			Hostname: host, Port: port, Interval: 10 * time.Millisecond, Timeout: time.Second,
		}
	})
}

// forExporterByFile runs a traces exporter whose receivers are listed in
// a file, which lists the one fake receiver.
func forExporterByFile(protocol string, stored ...string) *exporterSUT {
	path := filepath.Join(GinkgoT().TempDir(), "receivers.yaml")
	return forExporterFoundBy(protocol, stored, func(s *exporterSUT, c *statefulloadbalancingexporter.Config) {
		content := "receivers: [" + strconv.Quote(s.receivers[0].address) + "]\n...\n"
		Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())
		c.Receivers.File = &statefulloadbalancingexporter.FileReceiversConfig{Path: path, Interval: 10 * time.Millisecond}
	})
}

// forExporterBySRV runs a traces exporter over http whose receivers are
// the targets of an SRV name that cannot be looked up: an empty label
// makes Go refuse it without asking a DNS server.
func forExporterBySRV(stored ...string) *exporterSUT {
	return forExporterFoundBy("http", stored, func(_ *exporterSUT, c *statefulloadbalancingexporter.Config) {
		c.Receivers.DNSSRV = &statefulloadbalancingexporter.DNSSRVReceiversConfig{
			Name: "_otlp._tcp.receivers..example", Interval: 10 * time.Millisecond, Timeout: time.Second,
		}
	})
}

// forExporterFoundBy runs a traces exporter with one fake receiver, whose
// receivers discover sets. The ring kept on disk starts as version 1 of
// stored, when given.
func forExporterFoundBy(protocol string, stored []string, discover func(*exporterSUT, *statefulloadbalancingexporter.Config)) *exporterSUT {
	storage := newMemoryStorage()
	if len(stored) > 0 {
		state, err := json.Marshal(map[string]any{"current": 1, "receivers": stored, "shards": 64})
		Expect(err).WithOffset(2).NotTo(HaveOccurred())
		storage.set("state", string(state))
	}
	s := &exporterSUT{
		storage: storage, protocol: protocol, signals: []string{"traces"}, routingKey: []string{"route"},
		rings: map[ring.Version][]string{}, shardsOf: map[ring.Version]int{}, encodings: map[string]bool{}, keys: map[string][]byte{},
		versionHeader: receiver.DefaultVersionHeader, tokenHeader: receiver.DefaultStartTokenHeader,
		// The SUT's own check of the ring is for static receivers.
		changeWaits: true,
	}
	s.logCore, s.logs = observer.New(zap.InfoLevel)
	s.receivers = append(s.receivers, s.startReceiver())
	s.tune = func(c *statefulloadbalancingexporter.Config) {
		c.Receivers.Static = nil
		discover(s, c)
		tlsOf(c).Insecure = true
	}
	s.start()
	DeferCleanup(s.shutDownAll)
	return s
}

// hostAndPort is where the fake receiver listens.
func (s *exporterSUT) hostAndPort() (string, uint16) { return s.hostAndPortOf(0) }

// hostAndPortOf is where fake receiver i listens.
func (s *exporterSUT) hostAndPortOf(i int) (string, uint16) {
	address := s.receivers[i].address
	if s.protocol == "http" {
		parsed, err := url.Parse(address)
		Expect(err).WithOffset(2).NotTo(HaveOccurred())
		address = parsed.Host
	}
	host, portText, err := net.SplitHostPort(address)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	port, err := strconv.ParseUint(portText, 10, 16)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return host, uint16(port)
}

// ListedAddress is the one address the name resolves to, as DNS
// discovery writes it in the ring: host:port.
func (s *exporterSUT) ListedAddress() string {
	host, port := s.hostAndPort()
	return net.JoinHostPort(host, strconv.Itoa(int(port)))
}

// RingMembers lists the receivers of the ring in use.
func (s *exporterSUT) RingMembers() []string {
	var state struct {
		Receivers []string `json:"receivers"`
	}
	Expect(json.Unmarshal(s.storage.ring(), &state)).WithOffset(1).To(Succeed())
	return state.Receivers
}
