// Package tracecheck_test runs the real proposer, receiver guards and
// in-memory store in the small world of docs/tla/RingSwitch.tla, one step
// at a time, each step picked from a seed, and writes a trace of each run:
// one JSON line per step, in the model's words. `make tla-trace` then has
// the model checker follow each trace through the model
// (docs/tla/trace/README.md). This package holds only tests.
package tracecheck_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Runs of the proposer, the guards and the store in the model's world", func() {
	var sut *traceSUT

	Context("for every seed", func() {
		BeforeEach(func() { sut = forSeeds(seedCount()) })

		It("finish every ring change and save every call, and each writes its trace", func() {
			sut.RunAll()
			Expect(sut.Unfinished()).To(BeEmpty())
			Expect(sut.TracesWritten()).To(Equal(sut.Seeds()))
		})
	})

	Context("for one seed", func() {
		BeforeEach(func() { sut = forSeeds(1) })

		It("takes the same steps every time it runs", func() {
			Expect(sut.TraceOf(1)).To(Equal(sut.TraceOf(1)))
		})
	})

	Context("with fence calls answered without raising the floor, broken on purpose", func() {
		BeforeEach(func() { sut = forBrokenFences(brokenSeeds) })

		It("writes traces in which a fence call was answered without raising the floor", func() {
			sut.RunAll()
			Expect(sut.RunsWithoutUnraisedFence()).To(BeEmpty())
		})
	})
})

// brokenSeeds is how many broken runs `make tla-trace` must see refused.
const brokenSeeds = 5

// seedCount is TRACE_SEEDS, or 200: `make tla-trace SEEDS=2000` runs more.
func seedCount() uint64 {
	if n, err := strconv.ParseUint(os.Getenv("TRACE_SEEDS"), 10, 64); err == nil && n > 0 {
		return n
	}
	return 200
}

// traceSUT runs the world once per seed, and writes each trace to
// TRACE_DIR (or a folder of its own that is deleted after the test):
// seed-0001.ndjson and on, and the broken runs in broken/.
type traceSUT struct {
	seeds  uint64
	broken bool
	dir    string
	// unfinished names the seeds whose run did not finish.
	unfinished []string
	// withoutUnraised names the broken runs that never answered a fence
	// call without raising the floor, so their trace would prove nothing.
	withoutUnraised []string
	written         uint64
}

func forSeeds(seeds uint64) *traceSUT {
	return &traceSUT{seeds: seeds, dir: traceDir("")}
}

func forBrokenFences(seeds uint64) *traceSUT {
	return &traceSUT{seeds: seeds, broken: true, dir: traceDir("broken")}
}

func traceDir(sub string) string {
	if dir := os.Getenv("TRACE_DIR"); dir != "" {
		// docs/tla/trace/check.sh makes the folder and its broken/.
		return filepath.Clean(filepath.Join(dir, sub))
	}
	dir := filepath.Join(GinkgoT().TempDir(), sub)
	Expect(os.MkdirAll(dir, 0o750)).To(Succeed())
	return dir
}

// RunAll runs every seed and writes its trace.
func (s *traceSUT) RunAll() {
	for seed := uint64(1); seed <= s.seeds; seed++ {
		w := s.run(seed)
		Expect(w.log.save(s.path(seed))).To(Succeed())
		s.written++
	}
}

func (s *traceSUT) run(seed uint64) *world {
	w, err := newWorld(seed, s.broken)
	Expect(err).NotTo(HaveOccurred())
	finished, err := w.run()
	Expect(err).NotTo(HaveOccurred(), "seed %d", seed)
	if !finished {
		s.unfinished = append(s.unfinished, fmt.Sprintf("seed %d stopped at ring %d after %d steps", seed, w.stored().Current, w.steps))
	}
	if s.broken && w.receivers.fencesUnraised() == 0 {
		s.withoutUnraised = append(s.withoutUnraised, strconv.FormatUint(seed, 10))
	}
	return w
}

func (s *traceSUT) path(seed uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("seed-%04d.ndjson", seed))
}

// TraceOf runs one seed and gives its trace.
func (s *traceSUT) TraceOf(seed uint64) []byte {
	w := s.run(seed)
	path := filepath.Join(GinkgoT().TempDir(), "trace.ndjson")
	Expect(w.log.save(path)).To(Succeed())
	trace, err := os.ReadFile(filepath.Clean(path))
	Expect(err).NotTo(HaveOccurred())
	Expect(bytes.Count(trace, []byte("\n"))).To(BeNumerically(">", 1))
	return trace
}

func (s *traceSUT) Seeds() uint64                      { return s.seeds }
func (s *traceSUT) TracesWritten() uint64              { return s.written }
func (s *traceSUT) Unfinished() []string               { return s.unfinished }
func (s *traceSUT) RunsWithoutUnraisedFence() []string { return s.withoutUnraised }
