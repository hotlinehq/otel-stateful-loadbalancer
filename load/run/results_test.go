package run_test

import (
	"bytes"
	"os"
	"path/filepath"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/fakes"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The results of a run", func() {
	var sut resultsSUT
	BeforeEach(func() { sut = forResults() })

	It("go to a new folder each run, never over an earlier one", func() {
		first := sut.NextRun()
		second := sut.NextRun()
		Expect(filepath.Base(first)).To(Equal("run-001"))
		Expect(filepath.Base(second)).To(Equal("run-002"))
	})

	It("give the cost per record from the Collector's numbers before and after", func() {
		result := run.Result{Records: 1000}
		result.SetCost(run.Snapshot{CPUSeconds: 1, AllocatedBytes: 1 << 20}, run.Snapshot{CPUSeconds: 1.5, AllocatedBytes: 3 << 20})
		Expect(result.CPUMicrosPerRecord).To(BeNumerically("~", 500, 0.001))
		Expect(result.AllocatedKBPerRecord).To(BeNumerically("~", 2.048, 0.001))
	})

	It("count as lost the records the load balancer accepted that never arrived", func() {
		Expect(sut.LostOf(10, 7)).To(Equal(int64(3)))
	})

	It("pass a repeat with nothing lost and no key on two owners", func() {
		Expect(run.Result{}.Problems()).To(BeEmpty())
	})

	It("name every broken promise of a repeat", func() {
		result := run.Result{Line: "outage-stop", Lost: 2, Summary: run.Summary{Failed: 1}, Delivery: fakes.Report{OlderOwner: 1}}
		Expect(result.Problems()).To(ConsistOf(
			ContainSubstring("2 records"),
			ContainSubstring("older owner"),
			ContainSubstring("1 calls failed"),
		))
	})

	It("name a promise a profile run broke by that run and its build, not by a repeat number", func() {
		result := run.Result{Line: "outage-stop", Build: run.Base, ProfileRun: true, Lost: 2}
		Expect(result.Problems()).To(ConsistOf(HavePrefix("outage-stop base profile run: 2 records")))
	})

	It("print one line per repeat, every repeat as it came", func() {
		table := sut.Table(
			run.Result{Line: "steady-logs-100", Build: run.Checkout, Repeat: 1, Summary: run.Summary{Calls: 10000, P95: 2.5}},
			run.Result{Line: "steady-logs-100", Build: run.Checkout, Repeat: 2, Summary: run.Summary{Calls: 10000, P95: 3.5}},
		)
		Expect(table).To(ContainSubstring("steady-logs-100"))
		Expect(table).To(ContainSubstring("2.50"))
		Expect(table).To(ContainSubstring("3.50"))
	})

	It("set each load balancer repeat beside the direct repeat of the same rate, as the overhead", func() {
		table := sut.Overhead(
			run.Result{Line: "steady-logs-100", Repeat: 1, Summary: run.Summary{P50: 3, P95: 5, P99: 9}},
			run.Result{Line: "direct-logs-100", Repeat: 1, Summary: run.Summary{P50: 1, P95: 2, P99: 3}},
		)
		Expect(table).To(MatchRegexp(`steady-logs-100\s+1\s+2.00\s+3.00\s+6.00`))
	})

	It("give, side by side, the checkout's range of change against the other build", func() {
		table := sut.Compare(
			run.Result{Line: "steady-logs-100", Build: run.Base, Repeat: 1, CPUMicrosPerRecord: 10},
			run.Result{Line: "steady-logs-100", Build: run.Base, Repeat: 2, CPUMicrosPerRecord: 10},
			run.Result{Line: "steady-logs-100", Build: run.Checkout, Repeat: 1, CPUMicrosPerRecord: 9},
			run.Result{Line: "steady-logs-100", Build: run.Checkout, Repeat: 2, CPUMicrosPerRecord: 11},
		)
		Expect(table).To(MatchRegexp(`steady-logs-100\s+cpu us/record\s+-10% to \+10%`))
	})

	It("save each repeat's result to its folder", func() {
		folder := sut.Saved(run.Result{Line: "steady-logs-100", Records: 5})
		raw, err := os.ReadFile(filepath.Clean(filepath.Join(folder, "result.json")))
		Expect(err).NotTo(HaveOccurred())
		Expect(string(raw)).To(ContainSubstring(`"records": 5`))
	})
})

type resultsSUT struct{ out string }

func forResults() resultsSUT { return resultsSUT{out: GinkgoT().TempDir()} }

func (s resultsSUT) NextRun() string {
	folder, err := run.NextRunFolder(s.out)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return folder
}

func (s resultsSUT) LostOf(accepted, delivered int) int64 {
	return run.Lost(recordSetOf(accepted), recordSetOf(delivered))
}

func (s resultsSUT) Table(results ...run.Result) string {
	var out bytes.Buffer
	Expect(run.WriteTable(&out, results)).WithOffset(1).To(Succeed())
	return out.String()
}

func (s resultsSUT) Overhead(results ...run.Result) string {
	var out bytes.Buffer
	Expect(run.WriteOverhead(&out, results)).WithOffset(1).To(Succeed())
	return out.String()
}

func (s resultsSUT) Compare(results ...run.Result) string {
	var out bytes.Buffer
	Expect(run.WriteCompare(&out, results)).WithOffset(1).To(Succeed())
	return out.String()
}

func (s resultsSUT) Saved(result run.Result) string {
	folder := filepath.Join(s.out, "repeat")
	Expect(result.Save(folder)).WithOffset(1).To(Succeed())
	return folder
}
