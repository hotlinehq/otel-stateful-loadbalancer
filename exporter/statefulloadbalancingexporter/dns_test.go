package statefulloadbalancingexporter_test

import (
	"encoding/json"
	"net"
	"net/url"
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
// internal/dns.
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

// forExporterByDNS runs a traces exporter whose receivers are the
// addresses of a name, with one fake receiver at that name's address. The
// ring kept on disk starts as version 1 of stored, when given.
func forExporterByDNS(protocol string, stored ...string) *exporterSUT {
	storage := newMemoryStorage()
	if len(stored) > 0 {
		state, err := json.Marshal(map[string]any{"current": 1, "receivers": stored})
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		storage.set("state", string(state))
	}
	s := &exporterSUT{
		storage: storage, protocol: protocol, signals: []string{"traces"}, routingKey: []string{"route"},
		rings: map[ring.Version][]string{}, encodings: map[string]bool{}, keys: map[string][]byte{},
		versionHeader: receiver.DefaultVersionHeader, tokenHeader: receiver.DefaultStartTokenHeader,
		// The SUT's own check of the ring is for static receivers.
		changeWaits: true,
	}
	s.logCore, s.logs = observer.New(zap.InfoLevel)
	s.receivers = append(s.receivers, s.startReceiver())
	host, port := s.hostAndPort()
	s.tune = func(c *statefulloadbalancingexporter.Config) {
		c.Receivers.Static = nil
		c.Receivers.DNS = &statefulloadbalancingexporter.DNSReceiversConfig{
			Hostname: host, Port: port, Interval: 10 * time.Millisecond, Timeout: time.Second,
		}
		c.TLS.Insecure = true
	}
	s.start()
	DeferCleanup(s.shutDownAll)
	return s
}

// hostAndPort is where the fake receiver listens.
func (s *exporterSUT) hostAndPort() (string, uint16) {
	address := s.receivers[0].address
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
