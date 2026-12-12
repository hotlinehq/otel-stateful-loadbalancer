package batch_test

import (
	"path/filepath"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The record numbers a run has seen", func() {
	var sut recordSetSUT
	BeforeEach(func() { sut = forRecordSet() })

	It("says a number is new the first time and a repeat after", func() {
		Expect(sut.See(5)).To(BeTrue())
		Expect(sut.See(5)).To(BeFalse())
		Expect(sut.Count()).To(Equal(int64(1)))
	})

	It("takes a batch's numbers at once", func() {
		sut.SeeBatch(100, 4)
		Expect(sut.Has(100)).To(BeTrue())
		Expect(sut.Has(103)).To(BeTrue())
		Expect(sut.Has(104)).To(BeFalse())
		Expect(sut.Count()).To(Equal(int64(4)))
	})

	It("grows to any number, from many goroutines at once", func() {
		sut.SeeFromGoroutines(1_000_000, 8)
		Expect(sut.Count()).To(Equal(int64(8)))
		Expect(sut.Has(7_000_000)).To(BeTrue())
	})

	It("counts the numbers of one set the other lacks", func() {
		sut.SeeBatch(0, 10)
		other := batch.NewRecordSet()
		other.SeeBatch(0, 7)
		Expect(sut.Missing(other)).To(Equal(int64(3)))
		Expect(other.Missing(sut.seen)).To(Equal(int64(0)))
	})

	It("is saved to a file and read back the same", func() {
		sut.SeeBatch(10, 3)
		sut.See(999)
		back := sut.SavedAndRead()
		Expect(back.Count()).To(Equal(int64(4)))
		Expect(back.Has(999)).To(BeTrue())
		Expect(back.Has(11)).To(BeTrue())
	})

	It("fails to read a file that is not there", func() {
		_, err := batch.ReadRecordSet(filepath.Join(GinkgoT().TempDir(), "none"))
		Expect(err).To(HaveOccurred())
	})

	It("fails to save where no file can be written", func() {
		Expect(sut.seen.Save(filepath.Join(GinkgoT().TempDir(), "no", "such", "folder"))).NotTo(Succeed())
	})
})

type recordSetSUT struct{ seen *batch.RecordSet }

func forRecordSet() recordSetSUT { return recordSetSUT{seen: batch.NewRecordSet()} }

func (s recordSetSUT) See(n int64) bool                     { return s.seen.See(n) }
func (s recordSetSUT) SeeBatch(first int64, n int)          { s.seen.SeeBatch(first, n) }
func (s recordSetSUT) Has(n int64) bool                     { return s.seen.Has(n) }
func (s recordSetSUT) Count() int64                         { return s.seen.Count() }
func (s recordSetSUT) Missing(other *batch.RecordSet) int64 { return s.seen.Missing(other) }

func (s recordSetSUT) SeeFromGoroutines(step int64, n int) {
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { s.seen.See(int64(i) * step) })
	}
	wg.Wait()
}

func (s recordSetSUT) SavedAndRead() *batch.RecordSet {
	file := filepath.Join(GinkgoT().TempDir(), "seen")
	Expect(s.seen.Save(file)).WithOffset(1).To(Succeed())
	back, err := batch.ReadRecordSet(file)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return back
}
