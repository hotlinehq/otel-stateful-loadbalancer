package run_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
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
		Expect(sut.RepeatsIn(folder)).To(ConsistOf("checkout-1", "checkout-2", "checkout-3", "checkout-profile"))
		Expect(sut.ResultOf(folder, "checkout-1")).To(ContainSubstring(`"lost": 0`))
		Expect(sut.ResultOf(folder, "checkout-1")).To(MatchRegexp(`"records": [1-9][0-9]+`))
		// The Collector's own numbers were read: the sink refuses a push
		// whose shard ages lack their attributes, so this would stay 0.
		Expect(sut.ResultOf(folder, "checkout-1")).To(MatchRegexp(`"peak_resident_mb": [1-9]`))
	})

	It("takes a processor and a memory profile in one extra run, kept out of the table", func() {
		folder, problems := sut.RunTiny()
		Expect(problems).To(BeEmpty())
		Expect(sut.ProfilesIn(folder)).To(ConsistOf("cpu.pprof", "allocs.pprof"))
		Expect(sut.TableOf(folder)).NotTo(ContainSubstring("profile"))
		Expect(sut.RowsOf(folder)).To(Equal(3))
	})

	It("sends both profiles to Pyroscope under the line's name when its address is set", func() {
		pyroscope := forPyroscope()
		DeferCleanup(pyroscope.Close)
		sut.SendingProfilesTo(pyroscope.URL())
		sut.RunTiny()
		received := pyroscope.Received()
		Expect(received).To(HaveLen(2))
		for _, profile := range received {
			Expect(profile.name).To(Equal("stateful-loadbalancer-load{load_line=tiny,load_signal=logs,load_rate=5,service_version=test}"))
			Expect(profile.profile).NotTo(BeEmpty())
		}
	})

	It("only warns when Pyroscope refuses the profiles, as they are in the results anyway", func() {
		pyroscope := forPyroscope()
		DeferCleanup(pyroscope.Close)
		pyroscope.Refusing()
		sut.SendingProfilesTo(pyroscope.URL())
		folder, _ := sut.RunTiny()
		Expect(sut.ProfilesIn(folder)).To(ConsistOf("cpu.pprof", "allocs.pprof"))
		Expect(sut.Log()).To(ContainSubstring("warning: sending cpu.pprof to Pyroscope failed"))
	})

	It("keeps the tables and goes on when a build cannot take profiles, as an older build", func() {
		folder, problems := sut.RunTinyWith(sut.CollectorWithoutProfilePages())
		Expect(problems).To(BeEmpty())
		Expect(sut.RowsOf(folder)).To(Equal(3))
		Expect(sut.Log()).To(ContainSubstring("warning: tiny, checkout, profile run"))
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
	env           map[string]string
	log           bytes.Buffer
}

func forRun() runSUT {
	s := runSUT{
		out:       GinkgoT().TempDir(),
		collector: filepath.Join("..", "out", "otelcol", "otelcol-load"),
		k6:        filepath.Join("..", "out", "k6"),
		script:    filepath.Join("..", "k6", "load.js"),
		env:       map[string]string{},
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
		Env: s.env, Log: &s.log,
	}
}

func (s *runSUT) SendingProfilesTo(pyroscope string) {
	s.env["GRAFANA_PYROSCOPE_URL"] = pyroscope
}

func (s *runSUT) Log() string { return s.log.String() }

func (s *runSUT) RunTiny() (string, []string) {
	folder, problems, err := run.Run(context.Background(), s.options(s.collector))
	Expect(err).WithOffset(1).NotTo(HaveOccurred(), s.log.String())
	return folder, problems
}

func (s *runSUT) RunTinyWith(collector string) (string, []string) {
	folder, problems, err := run.Run(context.Background(), s.options(collector))
	Expect(err).WithOffset(1).NotTo(HaveOccurred(), s.log.String())
	return folder, problems
}

// CollectorWithoutProfilePages stands for a build from before the profile
// pages: it starts the real Collector, but refuses a config that names
// them, as such a build does.
func (s *runSUT) CollectorWithoutProfilePages() string {
	collector, err := filepath.Abs(s.collector)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	script := filepath.Join(GinkgoT().TempDir(), "otelcol-without-pprof")
	Expect(os.WriteFile(script, []byte("#!/bin/sh\n# $1 is --config, $2 its file.\nif grep -q pprof \"$2\"; then echo 'unknown extension: pprof' >&2; exit 1; fi\nexec "+collector+" \"$@\"\n"), 0o700)).WithOffset(1).To(Succeed()) //nolint:gosec // a test's own script
	return script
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

// ProfilesIn names the files of the extra run that takes profiles, other
// than those every repeat has.
func (s *runSUT) ProfilesIn(folder string) []string {
	entries, err := os.ReadDir(filepath.Join(folder, "tiny", "checkout-profile"))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	var names []string
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".pprof" {
			names = append(names, entry.Name())
		}
	}
	return names
}

func (s *runSUT) TableOf(folder string) string {
	raw, err := os.ReadFile(filepath.Clean(filepath.Join(folder, "table.txt")))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return string(raw)
}

// RowsOf counts the table's rows of the tiny line.
func (s *runSUT) RowsOf(folder string) int {
	return strings.Count(s.TableOf(folder), "tiny")
}
