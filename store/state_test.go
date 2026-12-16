package store_test

import (
	"encoding/json"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// How a store that keeps the state as JSON reads it back, and tells two
// states apart: one rule for every such store.
var _ = Describe("A stored state", func() {
	var sut *storedStateSUT
	BeforeEach(func() { sut = forStoredState() })

	It("reads back as the state that was written", func() {
		written := store.State{Current: 3, Receivers: []string{"r-0", "r-1"}, Next: 4, NextReceivers: []string{"r-0"}, Shards: 64, NextShards: 32}
		Expect(sut.ReadBack(written)).To(Equal(written))
	})

	It("reads a state with no change pending and no shard counts, as an older build wrote it", func() {
		Expect(sut.Read(`{"current":1,"receivers":["r-0"]}`)).
			To(Equal(store.State{Current: 1, Receivers: []string{"r-0"}}))
	})

	It("refuses text that names no ring, as an empty object, so a broken record is never read as no ring yet", func() {
		for _, text := range []string{`{}`, `{"current":1}`, `{"receivers":["r-0"]}`, ``, `not json`, `{"current":"one","receivers":[]}`} {
			Expect(sut.TryRead(text)).To(MatchError(store.ErrNotAState), text)
		}
	})

	It("is the same as another only when every field is", func() {
		a := store.State{Current: 3, Receivers: []string{"r-0"}, Next: 4, NextReceivers: []string{"r-0", "r-1"}, Shards: 64, NextShards: 64}
		Expect(store.Equal(a, a)).To(BeTrue())
		for _, change := range []func(*store.State){
			func(s *store.State) { s.Current = 2 },
			func(s *store.State) { s.Receivers = []string{"r-1"} },
			func(s *store.State) { s.Next = 5 },
			func(s *store.State) { s.NextReceivers = nil },
			func(s *store.State) { s.Shards = 32 },
			func(s *store.State) { s.NextShards = 32 },
		} {
			b := a
			change(&b)
			Expect(store.Equal(a, b)).To(BeFalse(), "%+v", b)
		}
	})
})

type storedStateSUT struct{}

func forStoredState() *storedStateSUT { return &storedStateSUT{} }

// ReadBack writes state as a store does and reads it again.
func (s *storedStateSUT) ReadBack(state store.State) store.State {
	text, err := json.Marshal(state)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return s.Read(string(text))
}

func (s *storedStateSUT) Read(text string) store.State {
	state, err := store.ParseState([]byte(text))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return state
}

func (s *storedStateSUT) TryRead(text string) error {
	_, err := store.ParseState([]byte(text))
	return err
}
