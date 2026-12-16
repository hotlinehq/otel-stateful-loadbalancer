// Package tracecheck_test runs the real boundary chain (store/folder/chain)
// in the small world of docs/tla/filestore/BoundaryChain.tla, one call to
// the folder at a time, each picked from a seed, and writes a trace of each
// run: one JSON line per call, in the model's words. `make tla-trace` then
// has the model checker follow each trace through the model
// (docs/tla/filestore/README.md). This package holds only tests.
package tracecheck_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Runs of the boundary chain in the model's world", func() {
	var sut *traceSUT

	Context("for every seed", func() {
		BeforeEach(func() { sut = forSeeds(seedCount()) })

		It("finish, never tell a writer a stray was written, and each writes its trace", func() {
			sut.RunAll()
			Expect(sut.Unfinished()).To(BeEmpty())
			Expect(sut.StraysConfirmed()).To(BeEmpty())
			Expect(sut.TracesWritten()).To(Equal(sut.Seeds()))
		})
	})

	Context("for one seed", func() {
		BeforeEach(func() { sut = forSeeds(1) })

		It("takes the same steps every time it runs", func() {
			Expect(sut.TraceOf(1)).To(Equal(sut.TraceOf(1)))
		})
	})

	Context("with writers that list no boundary files, broken on purpose", func() {
		BeforeEach(func() { sut = forBrokenWriters(brokenTraces) })

		It("writes traces in which a writer was told a stray was written", func() {
			sut.RunUntilBrokenTraces()
			Expect(sut.TracesWritten()).To(Equal(uint64(brokenTraces)))
		})
	})
})

// brokenTraces is how many broken runs `make tla-trace` must see refused.
const brokenTraces = 5

// maxBrokenSeeds bounds the search for broken runs that confirm a stray.
const maxBrokenSeeds = 2000

// seedCount is TRACE_SEEDS, or 200: `make tla-trace SEEDS=2000` runs more.
func seedCount() uint64 {
	if n, err := strconv.ParseUint(os.Getenv("TRACE_SEEDS"), 10, 64); err == nil && n > 0 {
		return n
	}
	return 200
}

// traceSUT runs the world once per seed, and writes each trace to
// FOLDER_TRACE_DIR (or a folder of its own that is deleted after the test):
// seed-0001.ndjson and on, and the broken runs in broken/.
type traceSUT struct {
	seeds      uint64
	broken     bool
	dir        string
	unfinished []string
	strays     []string
	written    uint64
}

func forSeeds(seeds uint64) *traceSUT {
	return &traceSUT{seeds: seeds, dir: traceDir("")}
}

func forBrokenWriters(traces uint64) *traceSUT {
	return &traceSUT{seeds: traces, broken: true, dir: traceDir("broken")}
}

func traceDir(sub string) string {
	if dir := os.Getenv("FOLDER_TRACE_DIR"); dir != "" {
		// docs/tla/filestore/trace-check.sh makes the folder and its broken/.
		return filepath.Clean(filepath.Join(dir, sub))
	}
	dir := filepath.Join(GinkgoT().TempDir(), sub)
	Expect(os.MkdirAll(dir, 0o750)).To(Succeed())
	return dir
}

func (s *traceSUT) Seeds() uint64 { return s.seeds }

func (s *traceSUT) RunAll() {
	for seed := uint64(1); seed <= s.seeds; seed++ {
		w := newWorld(seed, false)
		if !w.run() {
			s.unfinished = append(s.unfinished, strconv.FormatUint(seed, 10))
		}
		if w.strayConfirmed {
			s.strays = append(s.strays, strconv.FormatUint(seed, 10))
		}
		s.write(seed, w)
	}
}

// RunUntilBrokenTraces keeps the broken runs that told a writer a stray
// was written: only those show the check can fail.
func (s *traceSUT) RunUntilBrokenTraces() {
	for seed := uint64(1); seed <= maxBrokenSeeds && s.written < s.seeds; seed++ {
		w := newWorld(seed, true)
		if w.run() && w.strayConfirmed {
			s.write(seed, w)
		}
	}
}

func (s *traceSUT) write(seed uint64, w *world) {
	name := filepath.Join(s.dir, fmt.Sprintf("seed-%04d.ndjson", seed))
	Expect(os.WriteFile(name, w.ndjson(), 0o600)).WithOffset(1).To(Succeed())
	s.written++
}

func (s *traceSUT) TraceOf(seed uint64) string {
	w := newWorld(seed, false)
	w.run()
	return string(w.ndjson())
}

func (s *traceSUT) Unfinished() []string      { return s.unfinished }
func (s *traceSUT) StraysConfirmed() []string { return s.strays }
func (s *traceSUT) TracesWritten() uint64     { return s.written }
