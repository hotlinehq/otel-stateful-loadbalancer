package kubetest_test

import (
	"context"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube/kubetest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The Kubernetes store's object in memory refuses what the API server
// refuses, so the store's own tests over it mean what they say.
var _ = Describe("An object in memory", func() {
	It("refuses a write made from an old copy, or a second first write, as a conflict", func() {
		sut := forObject()
		first := sut.Write("first", "")
		Expect(sut.TryWrite("again", "")).To(MatchError(store.ErrConflict))
		sut.Write("second", first)
		Expect(sut.TryWrite("late", first)).To(MatchError(store.ErrConflict))
		Expect(sut.Body()).To(Equal("second"))
	})
})

type objectSUT struct {
	object *kubetest.Object
}

func forObject() *objectSUT { return &objectSUT{object: kubetest.NewObject()} }

// Write writes body over the copy revision, and gives the new revision.
func (s *objectSUT) Write(body, revision string) string {
	written, err := s.object.Put(context.Background(), []byte(body), revision)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return written
}

func (s *objectSUT) TryWrite(body, revision string) error {
	_, err := s.object.Put(context.Background(), []byte(body), revision)
	return err
}

func (s *objectSUT) Body() string {
	body, _, err := s.object.Get(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return string(body)
}
