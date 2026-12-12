package run_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// These run the real Collector and k6, built by `make load-build`. Without
// them they are skipped, so `go test` works on a fresh checkout; the pull
// request workflow builds them first.
var _ = Describe("A run through the real Collector and k6", Ordered, func() {
	var sut runSUT
	BeforeEach(func() { sut = forRun() })

	It("finishes a tiny line with nothing lost and every repeat kept", func() {
		folder, problems := sut.RunTiny()
		Expect(problems).To(BeEmpty())
		Expect(sut.RepeatsIn(folder)).To(ConsistOf("checkout-1", "checkout-2", "checkout-3"))
		Expect(sut.ResultOf(folder, "checkout-1")).To(ContainSubstring(`"lost": 0`))
		Expect(sut.ResultOf(folder, "checkout-1")).To(MatchRegexp(`"records": [1-9][0-9]+`))
		// The Collector's own numbers were read: the sink refuses a push
		// whose shard ages lack their attributes, so this would stay 0.
		Expect(sut.ResultOf(folder, "checkout-1")).To(MatchRegexp(`"peak_resident_mb": [1-9]`))
	})

	It("writes a second run to a new folder", func() {
		first, _ := sut.RunTiny()
		second, _ := sut.RunTiny()
		Expect(second).NotTo(Equal(first))
	})

	It("stops with a plain message when the Collector does not start", func() {
		err := sut.RunWithCollector("/no/such/otelcol")
		Expect(err).To(MatchError(ContainSubstring("tiny, checkout, repeat 1")))
	})
})

type runSUT struct {
	out           string
	collector, k6 string
	script        string
	log           bytes.Buffer
}

func forRun() runSUT {
	s := runSUT{
		out:       GinkgoT().TempDir(),
		collector: filepath.Join("..", "out", "otelcol", "otelcol-load"),
		k6:        filepath.Join("..", "out", "k6"),
		script:    filepath.Join("..", "k6", "load.js"),
	}
	for _, built := range []string{s.collector, s.k6} {
		if _, err := os.Stat(built); err != nil {
			Skip("run `make load-build` first: " + built + " is missing")
		}
	}
	return s
}

func tiny() run.Line {
	return run.Line{Name: "tiny", Signal: batch.Logs, Rate: 5, Duration: 3 * time.Second, KeysPerCall: 10}
}

func (s *runSUT) options(collector string) run.Options {
	return run.Options{
		Builds: []run.Build{{Label: run.Checkout, Collector: collector, Commit: "test"}},
		K6:     s.k6, Script: s.script, Out: s.out, Lines: []run.Line{tiny()},
		Env: map[string]string{}, Log: &s.log,
	}
}

func (s *runSUT) RunTiny() (string, []string) {
	folder, problems, err := run.Run(context.Background(), s.options(s.collector))
	Expect(err).WithOffset(1).NotTo(HaveOccurred(), s.log.String())
	return folder, problems
}

func (s *runSUT) RunWithCollector(collector string) error {
	_, _, err := run.Run(context.Background(), s.options(collector))
	return err
}

func (s *runSUT) RepeatsIn(folder string) []string {
	entries, err := os.ReadDir(filepath.Join(folder, "tiny"))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func (s *runSUT) ResultOf(folder, repeat string) string {
	raw, err := os.ReadFile(filepath.Clean(filepath.Join(folder, "tiny", repeat, "result.json")))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return string(raw)
}
