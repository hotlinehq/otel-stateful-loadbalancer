package store_test

import (
	"context"
	"testing"
	"testing/synctest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestStore(t *testing.T) {
	suite = t
	RegisterFailHandler(Fail)
	RunSpecs(t, "Store Suite")
}

// suite is the suite's own test, which every bubble below runs under.
var suite *testing.T

// bubble is the test of the spec running on the fake clock, nil between
// specs.
var bubble *testing.T

// onFakeClock runs each spec of a container in a bubble of Go's
// testing/synctest: time there is fake, and moves on only once every
// goroutine of the spec is waiting, so a spec waits no real time and times
// things exactly (scaffold decision 8). Build the sut in BeforeEach without
// starting anything, and stop what it starts with atEnd: a goroutine still
// waiting when the spec ends fails it.
var onFakeClock = AroundNode(func(ctx context.Context, node func(context.Context)) {
	synctest.Test(suite, func(t *testing.T) {
		bubble = t
		defer func() { bubble = nil }()
		defer GinkgoRecover()
		node(ctx)
	})
})

// atEnd runs stop when the spec ends, still inside its bubble.
func atEnd(stop func()) { bubble.Cleanup(stop) }
