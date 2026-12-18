package kube_test

import (
	"context"
	"testing"
	"testing/synctest"

	"k8s.io/klog/v2"

	. "github.com/onsi/ginkgo/v2"
	"github.com/onsi/ginkgo/v2/types"
	. "github.com/onsi/gomega"
)

func TestKube(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Kube Suite", withSuite(t))
}

var _ = BeforeSuite(func() {
	// client-go logs each Lease step; keep it with the test's own output.
	klog.SetOutput(GinkgoWriter)
	klog.LogToStderr(false)
})

// suiteKey is where withSuite keeps the suite's own test in the context of
// every node.
type suiteKey struct{}

// withSuite hands t, the suite's own test, to every node, as each bubble of
// onFakeClock runs under it.
func withSuite(t *testing.T) types.AroundNodeDecorator {
	return AroundNode(func(ctx context.Context) context.Context {
		return context.WithValue(ctx, suiteKey{}, t)
	})
}

// onFakeClock runs every spec of a container in a bubble of Go's
// testing/synctest (scaffold decision 8). Time there is fake: it moves on
// only once every goroutine of the spec waits, so a spec waits no real time
// and can check a time exactly. Every node of one spec, its BeforeEach, It
// and cleanups, runs in the same bubble, one after another, so a sut built
// in BeforeEach works as before. A goroutine still waiting when the spec's
// cleanups are done fails the run, as nothing could ever wake it.
//
// A spec that waits on the network, a system call or a lock cannot use it:
// the fake clock does not see such a goroutine waiting, so time never moves
// on.
func onFakeClock() types.AroundNodeDecorator {
	// open is the bubble of the spec running now, nil between specs.
	// Ginkgo runs one spec at a time in a process.
	var open *bubble
	return AroundNode(func(ctx context.Context, node func(context.Context)) {
		if open == nil {
			suite, _ := ctx.Value(suiteKey{}).(*testing.T)
			open = openBubble(suite)
			DeferCleanup(func() { open.last = true })
		}
		open.run(func() { node(ctx) })
		if open.last {
			open.close()
			open = nil
		}
	})
}

// bubble runs the nodes of one spec, one after another, in one synctest
// bubble.
type bubble struct {
	nodes chan func()
	ended chan struct{}
	last  bool
}

func openBubble(suite *testing.T) *bubble {
	b := &bubble{nodes: make(chan func()), ended: make(chan struct{})}
	go func() {
		defer close(b.ended)
		synctest.Test(suite, func(*testing.T) {
			for node := range b.nodes {
				node()
			}
		})
	}()
	return b
}

// run runs node in the bubble and waits until it is done. A failed
// expectation in node stops node and is told to Ginkgo as usual.
func (b *bubble) run(node func()) {
	done := make(chan struct{})
	b.nodes <- func() {
		defer close(done)
		defer GinkgoRecover()
		node()
	}
	<-done
}

// close ends the bubble once the spec's last cleanup ran.
func (b *bubble) close() {
	close(b.nodes)
	<-b.ended
}
