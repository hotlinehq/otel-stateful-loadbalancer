package run_test

import (
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The lines make load runs", func() {
	var sut linesSUT
	BeforeEach(func() { sut = forLines() })

	It("have names that never repeat", func() {
		Expect(sut.Names()).To(HaveLen(len(sut.lines)))
	})

	It("send logs, traces and metrics in the steady lines, and logs only in the failure lines (Q3)", func() {
		Expect(sut.SignalsOfSteadyLines()).To(ConsistOf(batch.Logs, batch.Traces, batch.Metrics))
		Expect(sut.SignalsOfFailureLines()).To(ConsistOf(batch.Logs))
	})

	It("have a receiver down both ways: answering 503, and its process stopped (Q4)", func() {
		Expect(sut.FaultKinds()).To(ContainElements(run.Refuse, run.Stop, run.AddReceiver))
	})

	It("give calls a few keys each, and keep one line spread over every shard, the worst case (Q6)", func() {
		Expect(sut.KeysPerCallOf("steady-logs-100")).To(Equal(run.DefaultKeysPerCall))
		Expect(sut.KeysPerCallOf("spread-logs-50")).To(Equal(run.BatchSize))
	})

	It("end every fault before the line ends, so the queues can drain", func() {
		for _, line := range sut.lines {
			Expect(line.Fault.To).To(BeNumerically("<=", line.Duration), line.Name)
		}
	})

	It("are picked by name, keeping the order of the list", func() {
		picked, err := run.Pick(sut.lines, []string{"outage-refuse", "steady-logs-100"})
		Expect(err).NotTo(HaveOccurred())
		Expect(picked).To(HaveLen(2))
		Expect(picked[0].Name).To(Equal("steady-logs-100"))
	})

	It("are all picked when no name is given", func() {
		picked, err := run.Pick(sut.lines, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(picked).To(HaveLen(len(sut.lines)))
	})

	It("refuse a name that is no line", func() {
		_, err := run.Pick(sut.lines, []string{"steady-profiles-1"})
		Expect(err).To(MatchError(run.ErrUnknownLine))
	})

	It("can be shortened, for a quick check that everything starts", func() {
		short := run.Shortened(sut.lines, 3*time.Second)
		for _, line := range short {
			Expect(line.Duration).To(BeNumerically("<=", 3*time.Second))
			Expect(line.Fault.To).To(BeNumerically("<=", line.Duration))
			Expect(line.Fault.From).To(BeNumerically("<=", line.Fault.To))
		}
	})
})

type linesSUT struct{ lines []run.Line }

func forLines() linesSUT { return linesSUT{lines: run.Lines()} }

func (s linesSUT) Names() map[string]bool {
	names := map[string]bool{}
	for _, line := range s.lines {
		names[line.Name] = true
	}
	return names
}

func (s linesSUT) SignalsOfSteadyLines() []batch.Signal {
	return s.signals(func(line run.Line) bool { return line.Fault.Kind == run.NoFault && !line.Direct })
}

func (s linesSUT) SignalsOfFailureLines() []batch.Signal {
	return s.signals(func(line run.Line) bool { return line.Fault.Kind != run.NoFault })
}

func (s linesSUT) signals(keep func(run.Line) bool) []batch.Signal {
	seen := map[batch.Signal]bool{}
	var signals []batch.Signal
	for _, line := range s.lines {
		if keep(line) && !seen[line.Signal] {
			seen[line.Signal] = true
			signals = append(signals, line.Signal)
		}
	}
	return signals
}

func (s linesSUT) KeysPerCallOf(name string) int {
	picked, err := run.Pick(s.lines, []string{name})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return picked[0].KeysPerCall()
}

func (s linesSUT) FaultKinds() []run.FaultKind {
	var kinds []run.FaultKind
	for _, line := range s.lines {
		kinds = append(kinds, line.Fault.Kind)
	}
	return kinds
}
