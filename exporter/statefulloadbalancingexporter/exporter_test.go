package statefulloadbalancingexporter_test

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter of docs/spec.md, "Normal work": it splits each batch by
// routing key, sends each part to the key's owner in the ring of the moment
// with that ring's version, keeps anything not answered 200 and routes it
// again (work plan, step 3).
var _ = Describe("The exporter", func() {
	var sut *exporterSUT

	for _, signal := range []string{"traces", "logs"} {
		Context("for "+signal+", routing by attributes, ring 8 with two receivers", func() {
			BeforeEach(func() { sut = forExporter(signal, "attributes", "route") })

			It("sends each key to its one owner, with the version of the ring that picked it", func() {
				// Enough keys that both receivers own some, whatever their ports.
				sut.Send(letters()...)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
				Expect(sut.WrongOwners()).To(BeEmpty())
				Expect(sut.Versions()).To(ConsistOf(ring.Version(8)))
				Expect(sut.ReceiversThatGotData()).To(HaveLen(2))
			})

			It("keeps data a receiver refuses with 503, retries only that part, and sends it once the receiver accepts", func() {
				sut.Refuse(0)
				sut.Send("a", "b", "c", "d", "e", "f", "g", "h")
				Eventually(sut.Refusals).Should(BeNumerically(">", 2))
				sut.Accept(0)
				// Each label once: the healthy receiver never got its part twice.
				Eventually(sut.Delivered).Should(ConsistOf("a", "b", "c", "d", "e", "f", "g", "h"))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("routes a retry again: after a ring change, refused data goes to its new owner with the new version", func() {
				sut.Refuse(0)
				sut.Send("a", "b", "c", "d", "e", "f", "g", "h")
				Eventually(sut.Refusals).Should(BeNumerically(">", 0))
				sut.SwitchRing(1)
				Eventually(sut.Delivered).Should(ConsistOf("a", "b", "c", "d", "e", "f", "g", "h"))
				Expect(sut.WrongOwners()).To(BeEmpty())
				Expect(sut.Versions()).To(ContainElement(ring.Version(9)))
			})

			It("never sends a part with another ring's version, also when the ring changes during a send", func() {
				sut.Hold()
				sut.Send("a", "b", "c", "d", "e", "f", "g", "h")
				Eventually(sut.Waiting).Should(BeNumerically(">", 0))
				sut.SwitchRing(0, 1, 2)
				sut.Release()
				Eventually(sut.SendOnceMore).Should(ContainElements(ring.Version(8), ring.Version(9)))
				Eventually(sut.Delivered).Should(ContainElements("a", "b", "c", "d", "e", "f", "g", "h"))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("keeps data while there is no ring yet, and sends it once the first ring is there", func() {
				sut = forExporterWithoutRing(signal, "attributes", "route")
				sut.Send("a", "b")
				Consistently(sut.Delivered, "300ms").Should(BeEmpty())
				sut.SwitchRing(0, 1)
				Eventually(sut.Delivered).Should(ConsistOf("a", "b"))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("keeps data for a receiver it cannot reach, and sends it once the ring no longer has that receiver", func() {
				sut.Stop(0)
				sut.Send("a", "b", "c", "d", "e", "f", "g", "h")
				Consistently(sut.Delivered, "300ms").ShouldNot(ConsistOf("a", "b", "c", "d", "e", "f", "g", "h"))
				sut.SwitchRing(1)
				Eventually(sut.Delivered).Should(ConsistOf("a", "b", "c", "d", "e", "f", "g", "h"))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("keeps data for a receiver whose address is not a URL, until the ring changes", func() {
				sut = forExporterWithoutRing(signal, "attributes", "route")
				sut.SwitchRingToAddresses("http://not a host")
				sut.Send("a", "b")
				Consistently(sut.Delivered, "300ms").Should(BeEmpty())
				sut.SwitchRing(1)
				Eventually(sut.Delivered).Should(ConsistOf("a", "b"))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("never follows a redirect, which would put a key on another receiver", func() {
				sut.Redirect(0, 1)
				sut.Send(letters()...)
				Eventually(sut.Redirects).Should(BeNumerically(">", 1))
				Expect(sut.WrongOwners()).To(BeEmpty())
				sut.EndRedirect(0)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("keeps its queue on disk across a restart", func() {
				sut = forExporterWithoutRing(signal, "attributes", "route")
				sut.Send("a", "b", "c")
				sut.Restart()
				sut.SwitchRing(0, 1)
				Eventually(sut.Delivered).Should(ContainElements("a", "b", "c"))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("sends compressed with gzip by default", func() {
				sut.Send("a")
				Eventually(sut.Delivered).Should(ConsistOf("a"))
				Expect(sut.Encodings()).To(ConsistOf("gzip"))
			})
		})
	}

	Context("with its settings changed", func() {
		It("sends the version in the header it is told to use", func() {
			sut = forTunedExporter("traces", func(c *statefulloadbalancingexporter.Config) { c.VersionHeader = "x-ring" }, "attributes", "route")
			sut.Send("a", "b")
			Eventually(sut.Delivered).Should(ConsistOf("a", "b"))
			Expect(sut.Versions()).To(ConsistOf(ring.Version(8)))
		})

		It("sends without compression when told to", func() {
			sut = forTunedExporter("traces", func(c *statefulloadbalancingexporter.Config) { c.Compression = "none" }, "attributes", "route")
			sut.Send("a")
			Eventually(sut.Delivered).Should(ConsistOf("a"))
			Expect(sut.Encodings()).To(ConsistOf(""))
		})

		It("gives up on a request after its timeout and sends it again", func() {
			sut = forTunedExporter("traces", func(c *statefulloadbalancingexporter.Config) { c.Timeout = 100 * time.Millisecond }, "attributes", "route")
			sut.Hold()
			sut.Send("a")
			Eventually(sut.Waiting).Should(BeNumerically(">", 1))
			sut.Release()
			Eventually(sut.Delivered).Should(ContainElement("a"))
		})
	})

	Context("with an odd stored state", func() {
		It("sends nothing by a ring of version 0, which no receiver accepts", func() {
			sut = forExporterFromState(0, 0, 1)
			sut.Send("a", "b")
			Consistently(sut.Requests, "300ms").Should(BeZero())
		})

		It("sends to an address that ends in a slash", func() {
			sut = forExporterWithoutRing("traces", "attributes", "route")
			sut.SwitchRingToAddresses(sut.URLOf(0) + "/")
			sut.Send("a", "b")
			Eventually(sut.Delivered).Should(ConsistOf("a", "b"))
		})
	})

	Context("routing traces by trace ID", func() {
		BeforeEach(func() { sut = forExporter("traces", "traceID") })

		It("sends every span of a trace to one owner, keyed by the trace ID's bytes", func() {
			sut.SendTraceSpans(map[byte]int{1: 3, 2: 2, 3: 4, 4: 1, 5: 2})
			Eventually(sut.Delivered).Should(HaveLen(12))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})
	})

	Context("routing logs by trace ID", func() {
		BeforeEach(func() { sut = forExporter("logs", "traceID") })

		It("sends every record of a trace to one owner, and still delivers records without a trace ID", func() {
			sut.SendTraceSpans(map[byte]int{1: 3, 2: 2, 0: 4})
			Eventually(sut.Delivered).Should(HaveLen(9))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})
	})

	Context("routing by service", func() {
		BeforeEach(func() { sut = forExporter("traces", "service") })

		It("keys each record by its resource's service.name, as attributes with service.name", func() {
			sut.SendServices("checkout", "cart", "search", "payment")
			Eventually(sut.Delivered).Should(ConsistOf("checkout", "cart", "search", "payment"))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})
	})

	Context("building a key from several attributes", func() {
		It("takes each from the resource, else the scope, else the record, and marks a missing one", func() {
			sut = forExporter("traces", "attributes", "tenant", "route", "span.name", "span.kind", "missing")
			sut.SendLayered()
			Eventually(sut.Delivered).Should(HaveLen(4))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})

		It("uses the log pseudo attributes log.severity and log.body", func() {
			sut = forExporter("logs", "attributes", "log.severity", "log.body")
			sut.SendLayered()
			Eventually(sut.Delivered).Should(HaveLen(4))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})
	})

	Context("starting", func() {
		It("refuses to start when the store extension is missing", func() {
			Expect(startWithExtensions(map[component.ID]component.Component{})).To(MatchError(statefulloadbalancingexporter.ErrStoreNotFound))
		})

		It("refuses to start when the store extension is not a store", func() {
			Expect(startWithExtensions(map[component.ID]component.Component{storeID(): notAStore{}})).To(MatchError(statefulloadbalancingexporter.ErrNotAStore))
		})

		It("refuses to start when its TLS settings cannot be loaded", func() {
			Expect(startWithCAFile("/no/such/ca.pem")).To(HaveOccurred())
		})

		It("refuses to start when the store cannot be watched", func() {
			Expect(startWithExtensions(map[component.ID]component.Component{storeID(): brokenStore{}})).To(MatchError(errWatch))
		})
	})
})

var errWatch = errors.New("cannot watch")

// letters are 26 routing key values.
func letters() []string { return strings.Split("abcdefghijklmnopqrstuvwxyz", "") }

func storeID() component.ID   { return component.MustNewID("ring_store") }
func storageID() component.ID { return component.MustNewID("file_storage") }

// exporterSUT runs the exporter against an in-memory store and fake
// receivers that decode what they get. Each record carries its key as
// recorded by the test, so the SUT can check every record reached the
// owner the ring of its version picks.
type exporterSUT struct {
	signal     string
	routingKey string
	attributes []string
	// tune changes the config before each start.
	tune      func(*statefulloadbalancingexporter.Config)
	header    string
	store     *store.Memory
	storage   *memoryStorage
	exporter  exporter.Traces
	logs      exporter.Logs
	running   component.Component
	receivers []*fakeReceiver

	lock      sync.Mutex
	rings     map[ring.Version][]string
	delivered []delivery
	refusals  int
	encodings map[string]bool
	waiting   int
	requests  int
	redirects int
	held      chan struct{}
	// keys maps each record's label to the key the exporter must route by.
	keys map[string][]byte
}

type delivery struct {
	label    string
	receiver string
	version  ring.Version
}

type fakeReceiver struct {
	server  *httptest.Server
	refuses bool
	// redirectTo, when set, answers 307 to that address.
	redirectTo string
}

func forExporter(signal, routingKey string, attributes ...string) *exporterSUT {
	s := forExporterWithoutRing(signal, routingKey, attributes...)
	s.SwitchRing(0, 1)
	return s
}

// forTunedExporter is forExporter with settings changed by tune.
func forTunedExporter(signal string, tune func(*statefulloadbalancingexporter.Config), routingKey string, attributes ...string) *exporterSUT {
	s := forExporterFrom(store.State{Current: 7}, signal, tune, routingKey, attributes...)
	s.SwitchRing(0, 1)
	return s
}

// forExporterWithoutRing starts with receivers but an empty ring 7 in the
// store; the first SwitchRing makes ring 8.
func forExporterWithoutRing(signal, routingKey string, attributes ...string) *exporterSUT {
	return forExporterFrom(store.State{Current: 7}, signal, nil, routingKey, attributes...)
}

// forExporterFromState starts from a stored state that names receivers by
// number, such as 0 for the first fake receiver.
func forExporterFromState(version ring.Version, receivers ...int) *exporterSUT {
	s := forExporterFrom(store.State{Current: 7}, "traces", nil, "attributes", "route")
	addresses := make([]string, 0, len(receivers))
	for _, i := range receivers {
		addresses = append(addresses, s.receivers[i].server.URL)
	}
	s.store = store.NewMemory(store.State{Current: version, Receivers: addresses})
	s.restartOn(s.store)
	return s
}

func forExporterFrom(state store.State, signal string, tune func(*statefulloadbalancingexporter.Config), routingKey string, attributes ...string) *exporterSUT {
	s := &exporterSUT{
		signal: signal, routingKey: routingKey, attributes: attributes, tune: tune,
		rings: map[ring.Version][]string{}, encodings: map[string]bool{}, keys: map[string][]byte{},
	}
	for range 4 {
		receiver := &fakeReceiver{}
		receiver.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.receive(receiver, w, r)
		}))
		DeferCleanup(receiver.server.Close)
		s.receivers = append(s.receivers, receiver)
	}
	s.store = store.NewMemory(state)
	s.storage = newMemoryStorage()
	s.start()
	DeferCleanup(func() {
		s.Release()
		Expect(s.running.Shutdown(context.Background())).To(Succeed())
	})
	return s
}

func (s *exporterSUT) start() {
	factory := statefulloadbalancingexporter.NewFactory()
	config := factory.CreateDefaultConfig().(*statefulloadbalancingexporter.Config)
	config.Store = storeID()
	config.Queue.Storage = configstorage.ID(storageID())
	config.RoutingKey = s.routingKey
	config.RoutingAttributes = s.attributes
	if s.tune != nil {
		s.tune(config)
	}
	s.header = config.VersionHeader
	settings := exportertest.NewNopSettings(factory.Type())
	host := hostWith(map[component.ID]component.Component{
		storeID():   memoryStore{Memory: s.store},
		storageID(): s.storage,
	})
	var err error
	if s.signal == "traces" {
		s.exporter, err = factory.CreateTraces(context.Background(), settings, config)
		s.running = s.exporter
	} else {
		s.logs, err = factory.CreateLogs(context.Background(), settings, config)
		s.running = s.logs
	}
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	Expect(s.running.Start(context.Background(), host)).WithOffset(2).To(Succeed())
}

// Restart stops the exporter and starts a new one on the same queue
// storage, as a sender pod that restarts with its volume.
func (s *exporterSUT) Restart() { s.restartOn(s.store) }

func (s *exporterSUT) restartOn(ringStore *store.Memory) {
	Expect(s.running.Shutdown(context.Background())).WithOffset(2).To(Succeed())
	s.store = ringStore
	s.start()
}

func startWithExtensions(extensions map[component.ID]component.Component) error {
	return startWith(extensions, "")
}

func startWithCAFile(path string) error {
	return startWith(map[component.ID]component.Component{storeID(): memoryStore{Memory: store.NewMemory(store.State{})}}, path)
}

func startWith(extensions map[component.ID]component.Component, caFile string) error {
	factory := statefulloadbalancingexporter.NewFactory()
	config := factory.CreateDefaultConfig().(*statefulloadbalancingexporter.Config)
	config.TLS.CAFile = caFile
	config.Store = storeID()
	config.Queue.Storage = configstorage.ID(storageID())
	extensions[storageID()] = newMemoryStorage()
	traces, err := factory.CreateTraces(context.Background(), exportertest.NewNopSettings(factory.Type()), config)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	err = traces.Start(context.Background(), hostWith(extensions))
	DeferCleanup(traces.Shutdown, context.Background())
	return err
}

// SwitchRing makes the next ring from the given receivers, as the proposer
// would: propose, every old receiver fenced, commit.
func (s *exporterSUT) SwitchRing(receivers ...int) {
	addresses := make([]string, 0, len(receivers))
	for _, i := range receivers {
		addresses = append(addresses, s.receivers[i].server.URL)
	}
	s.SwitchRingToAddresses(addresses...)
}

func (s *exporterSUT) SwitchRingToAddresses(addresses ...string) {
	from, err := s.store.Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	proposed, err := store.Propose(from, addresses)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(s.store.Swap(context.Background(), from, proposed)).WithOffset(1).To(Succeed())
	fenced := map[string]ring.Version{}
	for _, address := range from.Receivers {
		fenced[address] = proposed.Next
	}
	committed, err := store.Commit(proposed, fenced, nil)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.lock.Lock()
	s.rings[committed.Current] = addresses
	s.lock.Unlock()
	Expect(s.store.Swap(context.Background(), proposed, committed)).WithOffset(1).To(Succeed())
}

// Send sends one record per value of the first routing attribute, keyed by
// that value; the other attributes are left out.
func (s *exporterSUT) Send(values ...string) {
	if s.signal == "traces" {
		traces := ptrace.NewTraces()
		spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
		for _, value := range values {
			span := spans.AppendEmpty()
			span.Attributes().PutStr(s.attributes[0], value)
			span.Attributes().PutStr("label", value)
			s.expect(value, []byte(s.attributes[0]+"="+value+"|"))
		}
		s.sendTraces(traces)
		return
	}
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for _, value := range values {
		record := records.AppendEmpty()
		record.Attributes().PutStr(s.attributes[0], value)
		record.Attributes().PutStr("label", value)
		s.expect(value, []byte(s.attributes[0]+"="+value+"|"))
	}
	s.sendLogs(logs)
}

// SendTraceSpans sends, for each trace ID byte, that many records of the
// trace (byte 0: no trace ID).
func (s *exporterSUT) SendTraceSpans(counts map[byte]int) {
	traces := ptrace.NewTraces()
	spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for id, count := range counts {
		traceID := pcommon.TraceID{id, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, id}
		for n := range count {
			label := strconv.Itoa(int(id)) + "-" + strconv.Itoa(n)
			var key []byte
			if id != 0 {
				key = traceID[:]
			}
			s.expect(label, key)
			if s.signal == "traces" {
				span := spans.AppendEmpty()
				span.SetTraceID(traceID)
				span.Attributes().PutStr("label", label)
				continue
			}
			record := records.AppendEmpty()
			if id != 0 {
				record.SetTraceID(traceID)
			}
			record.Attributes().PutStr("label", label)
		}
	}
	if s.signal == "traces" {
		s.sendTraces(traces)
		return
	}
	s.sendLogs(logs)
}

func (s *exporterSUT) SendServices(services ...string) {
	traces := ptrace.NewTraces()
	for _, service := range services {
		resource := traces.ResourceSpans().AppendEmpty()
		resource.Resource().Attributes().PutStr("service.name", service)
		span := resource.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.Attributes().PutStr("label", service)
		s.expect(service, []byte("service.name="+service+"|"))
	}
	s.sendTraces(traces)
}

// SendLayered sends four records whose key attributes sit at different
// levels: the resource, the scope and the record, with the same name at
// two levels (the higher wins) and one name nowhere.
func (s *exporterSUT) SendLayered() {
	if s.signal == "traces" {
		traces := ptrace.NewTraces()
		resource := traces.ResourceSpans().AppendEmpty()
		resource.Resource().Attributes().PutStr("tenant", "acme")
		scope := resource.ScopeSpans().AppendEmpty()
		scope.Scope().Attributes().PutStr("route", "/cart")
		for n, name := range []string{"get", "put", "get", "post"} {
			span := scope.Spans().AppendEmpty()
			span.SetName(name)
			span.SetKind(ptrace.SpanKindServer)
			span.Attributes().PutStr("route", "/ignored")
			span.Attributes().PutStr("tenant", "ignored")
			label := strconv.Itoa(n)
			span.Attributes().PutStr("label", label)
			s.expect(label, []byte("tenant=acme|route=/cart|span.name="+name+"|span.kind=Server|missing=|"))
		}
		s.sendTraces(traces)
		return
	}
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for n, severity := range []string{"INFO", "WARN", "INFO", "ERROR"} {
		record := records.AppendEmpty()
		record.SetSeverityText(severity)
		record.Body().SetStr("body " + strconv.Itoa(n%2))
		label := strconv.Itoa(n)
		record.Attributes().PutStr("label", label)
		s.expect(label, []byte("log.severity="+severity+"|log.body=body "+strconv.Itoa(n%2)+"|"))
	}
	s.sendLogs(logs)
}

func (s *exporterSUT) expect(label string, key []byte) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.keys[label] = key
}

func (s *exporterSUT) sendTraces(traces ptrace.Traces) {
	Expect(s.exporter.ConsumeTraces(context.Background(), traces)).WithOffset(2).To(Succeed())
}

func (s *exporterSUT) sendLogs(logs plog.Logs) {
	Expect(s.logs.ConsumeLogs(context.Background(), logs)).WithOffset(2).To(Succeed())
}

// SendOnceMore sends one more record and gives the versions delivered so
// far: the exporter follows a new ring soon after the store has it, not
// at once.
func (s *exporterSUT) SendOnceMore() []ring.Version {
	s.lock.Lock()
	label := "more-" + strconv.Itoa(len(s.keys))
	s.lock.Unlock()
	s.Send(label)
	return s.Versions()
}

// Redirect makes receiver i answer every request with a redirect to
// receiver to; EndRedirect stops it.
func (s *exporterSUT) Redirect(i, to int) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.receivers[i].redirectTo = s.receivers[to].server.URL
}

func (s *exporterSUT) EndRedirect(i int) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.receivers[i].redirectTo = ""
}

func (s *exporterSUT) Redirects() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.redirects
}

// Requests counts every request the receivers got.
func (s *exporterSUT) Requests() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.requests
}

// URLOf gives receiver i's address.
func (s *exporterSUT) URLOf(i int) string { return s.receivers[i].server.URL }

// Stop shuts receiver i down: nothing answers at its address.
func (s *exporterSUT) Stop(i int) { s.receivers[i].server.Close() }

func (s *exporterSUT) Refuse(i int) { s.setRefuses(i, true) }
func (s *exporterSUT) Accept(i int) { s.setRefuses(i, false) }

func (s *exporterSUT) setRefuses(i int, refuses bool) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.receivers[i].refuses = refuses
}

// Hold keeps every receiver from answering until Release.
func (s *exporterSUT) Hold() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.held = make(chan struct{})
}

func (s *exporterSUT) Release() {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.held != nil {
		close(s.held)
		s.held = nil
	}
}

// Delivered lists the labels of the records the receivers accepted.
func (s *exporterSUT) Delivered() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	labels := make([]string, 0, len(s.delivered))
	for _, d := range s.delivered {
		labels = append(labels, d.label)
	}
	return labels
}

// WrongOwners lists every record that reached a receiver other than the
// owner its key has in the ring of the version it came with.
func (s *exporterSUT) WrongOwners() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var wrong []string
	for _, d := range s.delivered {
		key, known := s.keys[d.label]
		receivers, ringKnown := s.rings[d.version]
		if !known || !ringKnown {
			wrong = append(wrong, d.label+": unknown key or ring")
			continue
		}
		if key == nil {
			// No trace ID: any receiver of the ring is right.
			if !slices.Contains(receivers, d.receiver) {
				wrong = append(wrong, d.label)
			}
			continue
		}
		owners, err := ring.New(receivers)
		Expect(err).NotTo(HaveOccurred())
		if owners.Owner(key) != d.receiver {
			wrong = append(wrong, d.label)
		}
	}
	return wrong
}

func (s *exporterSUT) Versions() []ring.Version {
	s.lock.Lock()
	defer s.lock.Unlock()
	var versions []ring.Version
	for _, d := range s.delivered {
		if !slices.Contains(versions, d.version) {
			versions = append(versions, d.version)
		}
	}
	return versions
}

func (s *exporterSUT) ReceiversThatGotData() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var receivers []string
	for _, d := range s.delivered {
		if !slices.Contains(receivers, d.receiver) {
			receivers = append(receivers, d.receiver)
		}
	}
	return receivers
}

func (s *exporterSUT) Refusals() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.refusals
}

func (s *exporterSUT) Waiting() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.waiting
}

func (s *exporterSUT) Encodings() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var encodings []string
	for encoding := range s.encodings {
		encodings = append(encodings, encoding)
	}
	return encodings
}

// receive is one fake receiver: it waits while held, refuses when told to,
// and otherwise records each record it got.
func (s *exporterSUT) receive(receiver *fakeReceiver, w http.ResponseWriter, r *http.Request) {
	defer GinkgoRecover()
	s.lock.Lock()
	held := s.held
	s.waiting++
	s.lock.Unlock()
	if held != nil {
		<-held
	}
	body := s.readBody(r)
	s.lock.Lock()
	defer s.lock.Unlock()
	s.waiting--
	s.requests++
	version, err := ring.ParseVersion(r.Header.Get(s.header))
	Expect(err).NotTo(HaveOccurred())
	if receiver.redirectTo != "" {
		s.redirects++
		w.Header().Set("Location", receiver.redirectTo)
		w.WriteHeader(http.StatusTemporaryRedirect)
		return
	}
	if receiver.refuses {
		s.refusals++
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	for _, label := range s.labels(r.URL.Path, body) {
		s.delivered = append(s.delivered, delivery{label: label, receiver: receiver.server.URL, version: version})
	}
	w.WriteHeader(http.StatusOK)
}

func (s *exporterSUT) readBody(r *http.Request) []byte {
	var reader io.Reader = r.Body
	encoding := r.Header.Get("Content-Encoding")
	if encoding == "gzip" {
		unzipped, err := gzip.NewReader(r.Body)
		Expect(err).NotTo(HaveOccurred())
		reader = unzipped
	}
	s.lock.Lock()
	s.encodings[encoding] = true
	s.lock.Unlock()
	body, err := io.ReadAll(reader)
	Expect(err).NotTo(HaveOccurred())
	return body
}

func (s *exporterSUT) labels(path string, body []byte) []string {
	var labels []string
	switch path {
	case "/v1/traces":
		traces, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(body)
		Expect(err).NotTo(HaveOccurred())
		for _, resource := range traces.ResourceSpans().All() {
			for _, scope := range resource.ScopeSpans().All() {
				for _, span := range scope.Spans().All() {
					label, _ := span.Attributes().Get("label")
					labels = append(labels, label.Str())
				}
			}
		}
	case "/v1/logs":
		logs, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(body)
		Expect(err).NotTo(HaveOccurred())
		for _, resource := range logs.ResourceLogs().All() {
			for _, scope := range resource.ScopeLogs().All() {
				for _, record := range scope.LogRecords().All() {
					label, _ := record.Attributes().Get("label")
					labels = append(labels, label.Str())
				}
			}
		}
	default:
		Fail("unexpected path " + path)
	}
	return labels
}

// host is the Collector host the exporter starts in: it holds the
// extensions.
type host struct {
	extensions map[component.ID]component.Component
}

func hostWith(extensions map[component.ID]component.Component) component.Host {
	return host{extensions: extensions}
}

func (h host) GetExtensions() map[component.ID]component.Component { return h.extensions }

// memoryStore offers the in-memory store as a Collector extension.
type memoryStore struct {
	*store.Memory
}

func (memoryStore) Start(context.Context, component.Host) error { return nil }
func (memoryStore) Shutdown(context.Context) error              { return nil }

type notAStore struct{}

func (notAStore) Start(context.Context, component.Host) error { return nil }
func (notAStore) Shutdown(context.Context) error              { return nil }

type brokenStore struct{ notAStore }

func (brokenStore) Watch(context.Context) (<-chan store.State, error) { return nil, errWatch }

// memoryStorage stands in for file_storage: the queue's records, in memory.
type memoryStorage struct {
	lock   sync.Mutex
	values map[string][]byte
}

func newMemoryStorage() *memoryStorage { return &memoryStorage{values: map[string][]byte{}} }

func (*memoryStorage) Start(context.Context, component.Host) error { return nil }
func (*memoryStorage) Shutdown(context.Context) error              { return nil }

func (m *memoryStorage) GetClient(context.Context, component.Kind, component.ID, string) (storage.Client, error) {
	return m, nil
}

func (m *memoryStorage) Get(_ context.Context, key string) ([]byte, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	return m.values[key], nil
}

func (m *memoryStorage) Set(_ context.Context, key string, value []byte) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.values[key] = value
	return nil
}

func (m *memoryStorage) Delete(_ context.Context, key string) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	delete(m.values, key)
	return nil
}

func (m *memoryStorage) Batch(_ context.Context, operations ...*storage.Operation) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	for _, operation := range operations {
		switch operation.Type {
		case storage.Get:
			operation.Value = m.values[operation.Key]
		case storage.Set:
			m.values[operation.Key] = operation.Value
		case storage.Delete:
			delete(m.values, operation.Key)
		}
	}
	return nil
}

func (*memoryStorage) Close(context.Context) error { return nil }
