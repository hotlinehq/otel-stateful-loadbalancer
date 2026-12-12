package batch_test

import (
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Batches the load test sends", func() {
	for _, signal := range []batch.Signal{batch.Logs, batch.Traces, batch.Metrics} {
		Context("of "+string(signal), func() {
			var sut batchSUT
			BeforeEach(func() { sut = forBatches(signal) })

			It("carry each record's number and key, read back as sent", func() {
				first := sut.Make()
				Expect(sut.ReadBack()).To(Equal(sut.Expected(first)))
			})

			It("number records on from the last batch, so no number repeats", func() {
				Expect(sut.Make()).To(Equal(int64(0)))
				Expect(sut.Make()).To(Equal(int64(sut.size)))
			})

			It("spread records over the keys in turn", func() {
				sut.Make()
				sut.Make()
				Expect(sut.KeysOfLastBatch()).To(Equal([]int64{1, 2, 0, 1}))
			})
		})
	}

	It("gives each batch one key, in turn, when asked to, as from one client", func() {
		maker, err := batch.NewMaker(batch.Logs, 3, 5, 1)
		Expect(err).NotTo(HaveOccurred())
		var keys []int64
		for range 2 {
			body, _ := maker.Make(time.Now())
			Expect(batch.Read(batch.Logs, body, func(_, key int64) { keys = append(keys, key) })).To(Succeed())
		}
		Expect(keys).To(Equal([]int64{0, 0, 0, 1, 1, 1}))
	})

	It("puts a key's spans in one trace, so routing by trace_id routes by key", func() {
		Expect(batch.TraceIDOf(7)).To(Equal(batch.TraceIDOf(7)))
		Expect(batch.TraceIDOf(7)).NotTo(Equal(batch.TraceIDOf(8)))
		Expect(batch.TraceIDOf(0).IsEmpty()).To(BeFalse())
	})

	It("knows the three signals and their OTLP paths", func() {
		for _, name := range []string{"logs", "traces", "metrics"} {
			signal, err := batch.ParseSignal(name)
			Expect(err).NotTo(HaveOccurred())
			Expect(signal.Path()).To(Equal("/v1/" + name))
		}
	})

	It("refuses profiles and unknown signals", func() {
		_, err := batch.ParseSignal("profiles")
		Expect(err).To(MatchError(batch.ErrSignal))
		_, err = batch.NewMaker("profiles", 1, 1, 1)
		Expect(err).To(MatchError(batch.ErrSignal))
		Expect(batch.Read("profiles", nil, func(int64, int64) {})).To(MatchError(batch.ErrSignal))
	})

	It("refuses an empty batch, no keys, or more keys a call than records", func() {
		for _, wrong := range [][3]int{{0, 1, 1}, {1, 0, 1}, {1, 1, 0}, {2, 5, 3}} {
			_, err := batch.NewMaker(batch.Logs, wrong[0], wrong[1], wrong[2])
			Expect(err).To(MatchError(batch.ErrBatchShape), "%v", wrong)
		}
	})

	It("refuses a body that is not OTLP, and a record without its number", func() {
		for _, signal := range []batch.Signal{batch.Logs, batch.Traces, batch.Metrics} {
			Expect(batch.Read(signal, []byte("not protobuf"), func(int64, int64) {})).To(HaveOccurred())
			Expect(batch.Read(signal, unmarked(signal), func(int64, int64) {})).To(MatchError(batch.ErrRecord))
		}
	})
})

type batchSUT struct {
	signal batch.Signal
	size   int
	maker  *batch.Maker
	last   []byte
}

func forBatches(signal batch.Signal) batchSUT {
	maker, err := batch.NewMaker(signal, 4, 3, 4)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return batchSUT{signal: signal, size: 4, maker: maker}
}

func (s *batchSUT) Make() int64 {
	body, first := s.maker.Make(time.Unix(1700000000, 0))
	s.last = body
	return first
}

type record struct{ Seq, Key int64 }

func (s *batchSUT) ReadBack() []record {
	var got []record
	err := batch.Read(s.signal, s.last, func(seq, key int64) { got = append(got, record{seq, key}) })
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return got
}

func (s *batchSUT) Expected(first int64) []record {
	var want []record
	for seq := first; seq < first+int64(s.size); seq++ {
		want = append(want, record{seq, seq % 3})
	}
	return want
}

func (s *batchSUT) KeysOfLastBatch() []int64 {
	var keys []int64
	for _, r := range s.ReadBack() {
		keys = append(keys, r.Key)
	}
	return keys
}
