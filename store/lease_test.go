package store_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The proposer lease, the one rule every store holds the role with (store
// decision 32), over one record kept in memory: each process reaches it
// over a link of its own that a test can cut.
var _ = Describe("The proposer lease", onFakeClock(), func() {
	var sut *leaseSUT
	BeforeEach(func() { sut = forLease() })

	It("takes the role at once when no one held it, and names the holder", func() {
		sut.BecomeProposer(sut.Process("first"))
		Expect(sut.Holder()).To(Equal("first"))
	})

	It("lets only one of two processes hold the role, and passes it on once the holder gives it up", func() {
		_, resign := sut.BecomeProposerUntilResigned(sut.Process("first"))
		second := sut.StartBecomingProposer(sut.Process("second"))
		Consistently(second).WithTimeout(3 * testRetryPeriod).ShouldNot(BeClosed())
		resign()
		Eventually(second).Should(BeClosed())
		Expect(sut.Holder()).To(Equal("second"))
	})

	It("learns it lost the role when another process wrote the lease", func() {
		held := sut.BecomeProposer(sut.Process("first"))
		sut.GiveTheLeaseTo("someone-else")
		Eventually(held.Done()).Should(BeClosed())
	})

	It("learns it lost the role when it cannot renew the lease", func() {
		process := sut.Process("first")
		held := sut.BecomeProposer(process)
		sut.Cut(process)
		Eventually(held.Done()).Should(BeClosed())
	})

	It("has given the lease up by the time it tells the holder the role ended", func() {
		held, resign := sut.BecomeProposerUntilResigned(sut.Process("first"))
		resign()
		Eventually(held.Done()).Should(BeClosed())
		Expect(sut.Holder()).To(BeEmpty())
	})

	It("passes the role on a lease duration after a holder that died stopped renewing the lease, as timed on the taker's own clock", func() {
		first := sut.Process("first")
		sut.BecomeProposer(first)
		sut.Cut(first)
		Expect(sut.TimeToBecomeProposer(sut.Process("second"))).To(Equal(testLeaseDuration))
		Expect(sut.Holder()).To(Equal("second"))
	})

	It("ends the role of a holder whose renewal is slow by the time another process could take the lease, having given it up for a retry period", func() {
		process := sut.Process("first")
		held := sut.BecomeProposer(process)
		sut.SlowDown(process)
		Expect(sut.TimeToLose(held)).To(Equal(testLeaseDuration))
	})

	It("keeps the role while it renews, however long that is", func() {
		held := sut.BecomeProposer(sut.Process("first"))
		second := sut.StartBecomingProposer(sut.Process("second"))
		Consistently(held.Done()).WithTimeout(2 * testLeaseDuration).ShouldNot(BeClosed())
		Expect(second).NotTo(BeClosed())
	})

	It("keeps trying while it cannot reach the lease, and takes the role once it can", func() {
		process := sut.Process("first")
		sut.Cut(process)
		holds := sut.StartBecomingProposer(process)
		Consistently(holds).WithTimeout(3 * testRetryPeriod).ShouldNot(BeClosed())
		sut.Reconnect(process)
		Eventually(holds).Should(BeClosed())
	})

	It("stops trying, with the context's error, once the caller gives up", func() {
		sut.BecomeProposer(sut.Process("first"))
		Expect(sut.TryBecomingProposerUntilCancelled(sut.Process("second"))).To(MatchError(context.Canceled))
	})

	It("refuses times where the holder could not renew the lease before it ends", func() {
		for _, times := range []store.LeaseTimes{{Duration: time.Second}, {Duration: time.Second, RetryPeriod: time.Second}} {
			Expect(times.Check()).To(MatchError(store.ErrLeaseTimes), "%+v", times)
			Expect(sut.TryBecomingProposerWith(sut.Process("first"), times)).To(MatchError(store.ErrLeaseTimes))
		}
		Expect(leaseTimes().Check()).To(Succeed())
	})

	It("reports a lease it cannot reach once while it stays unreachable, though each failure reads differently", func() {
		process := sut.Process("first")
		sut.Cut(process)
		sut.StartBecomingProposer(process)
		Eventually(sut.Reads(process)).Should(BeNumerically(">=", 3))
		Expect(sut.Reports(process)()).To(HaveExactElements(MatchError(errCut)))
	})

	It("reports a write that fails", func() {
		process := sut.Process("first")
		sut.FailWrites(process)
		sut.StartBecomingProposer(process)
		Eventually(sut.Reports(process)).Should(HaveExactElements(MatchError(errWriteFailed)))
	})

	It("reports a failure again when it comes back after a try that went through", func() {
		sut.BecomeProposer(sut.Process("first"))
		waiting := sut.Process("second")
		sut.Cut(waiting)
		sut.StartBecomingProposer(waiting)
		Eventually(sut.Reports(waiting)).Should(HaveLen(1))
		sut.Reconnect(waiting)
		sut.WaitForReads(waiting, 2)
		sut.Cut(waiting)
		Eventually(sut.Reports(waiting)).Should(HaveLen(2))
	})

	It("does not report a write lost to another process, which is how taking the role works", func() {
		process := sut.Process("first")
		sut.LoseNextWrites(process, 2)
		Eventually(sut.StartBecomingProposer(process)).Should(BeClosed())
		Expect(sut.Reports(process)()).To(BeEmpty())
	})

	It("tries nothing when the caller has already given up", func() {
		process := sut.Process("first")
		Expect(sut.TryBecomingProposerAlreadyCancelled(process)).To(MatchError(context.Canceled))
		Expect(sut.Holder()).To(BeEmpty())
	})
})

// testRetryPeriod and testLeaseDuration are the times every test holds the
// role with. The clock is fake, so they wait no real time; they stay short
// so the waits of Eventually, a second by default, still cover a lease.
const (
	testRetryPeriod   = 20 * time.Millisecond
	testLeaseDuration = 300 * time.Millisecond
)

type leaseSUT struct {
	record *leaseRecord
	links  map[string]*leaseLink
}

func forLease() *leaseSUT {
	return &leaseSUT{record: &leaseRecord{}, links: map[string]*leaseLink{}}
}

// Process is one process, named name, over a link of its own.
func (s *leaseSUT) Process(name string) string {
	s.links[name] = &leaseLink{record: s.record}
	return name
}

// become asks for the role as process, its failures reported on its link.
func (s *leaseSUT) become(ctx context.Context, process string, times store.LeaseTimes) (context.Context, error) {
	link := s.links[process]
	return store.BecomeProposer(ctx, link, []byte(process), times, link.report)
}

// Reports are the failures process was told of, oldest first.
func (s *leaseSUT) Reports(process string) func() []error {
	return s.links[process].reported
}

// WaitForReads waits until process has read the lease n more times.
func (s *leaseSUT) WaitForReads(process string, n int32) {
	link := s.links[process]
	from := link.reads.Load()
	Eventually(link.reads.Load).WithOffset(1).Should(BeNumerically(">=", from+n))
}

// Reads counts the reads of the lease process made.
func (s *leaseSUT) Reads(process string) func() int32 { return s.links[process].reads.Load }

// FailWrites makes every write of process fail, and lets its reads
// through again.
func (s *leaseSUT) FailWrites(process string) {
	s.links[process].failWrites.Store(true)
	s.links[process].down.Store(false)
}

// LoseNextWrites makes the next n writes of process lose to another
// process, as two that try at once do.
func (s *leaseSUT) LoseNextWrites(process string, n int32) { s.links[process].lose.Store(n) }

// BecomeProposer waits until process holds the role, and gives the
// context that ends when it loses it.
func (s *leaseSUT) BecomeProposer(process string) context.Context {
	held, _ := s.BecomeProposerUntilResigned(process)
	return held
}

// BecomeProposerUntilResigned waits until process holds the role, and
// gives the function that resigns it.
func (s *leaseSUT) BecomeProposerUntilResigned(process string) (context.Context, context.CancelFunc) {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	held, err := s.become(ctx, process, leaseTimes())
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return held, resign
}

// StartBecomingProposer waits for the role in the background; the channel
// closes once process holds it.
func (s *leaseSUT) StartBecomingProposer(process string) <-chan struct{} {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	holds := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		if _, err := s.become(ctx, process, leaseTimes()); err == nil {
			close(holds)
		}
	}()
	return holds
}

// TryBecomingProposerUntilCancelled waits for the role, and gives up once
// process has looked at the lease a few times.
func (s *leaseSUT) TryBecomingProposerUntilCancelled(process string) error {
	ctx, giveUp := context.WithCancel(context.Background())
	defer giveUp()
	link := s.links[process]
	go func() {
		defer GinkgoRecover()
		Eventually(link.reads.Load).Should(BeNumerically(">=", 3))
		giveUp()
	}()
	_, err := s.become(ctx, process, leaseTimes())
	return err
}

// TryBecomingProposerAlreadyCancelled asks for the role with a context
// that has already ended.
func (s *leaseSUT) TryBecomingProposerAlreadyCancelled(process string) error {
	ctx, giveUp := context.WithCancel(context.Background())
	giveUp()
	_, err := s.become(ctx, process, leaseTimes())
	return err
}

// TryBecomingProposerWith asks for the role with times.
func (s *leaseSUT) TryBecomingProposerWith(process string, times store.LeaseTimes) error {
	_, err := s.become(context.Background(), process, times)
	return err
}

// TimeToBecomeProposer waits until process holds the role, and gives how
// long that took.
func (s *leaseSUT) TimeToBecomeProposer(process string) time.Duration {
	start := time.Now()
	s.BecomeProposer(process)
	return time.Since(start)
}

// TimeToLose waits until the role held ends, and gives how long that took.
func (s *leaseSUT) TimeToLose(held context.Context) time.Duration {
	start := time.Now()
	<-held.Done()
	return time.Since(start)
}

// SlowDown makes every write of process hang until its caller gives up, as
// a store that stopped answering does.
func (s *leaseSUT) SlowDown(process string) { s.links[process].slow.Store(true) }

// Cut stops process reaching the lease, as a process that dies or loses
// its network: it lets go of nothing.
func (s *leaseSUT) Cut(process string) { s.links[process].down.Store(true) }

// Reconnect lets process reach the lease again.
func (s *leaseSUT) Reconnect(process string) { s.links[process].down.Store(false) }

// GiveTheLeaseTo writes holder into the lease, as another process taking
// it would.
func (s *leaseSUT) GiveTheLeaseTo(holder string) {
	_, tag, err := s.record.Get(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	_, err = s.record.Put(context.Background(), []byte(holder), tag)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
}

// Holder is the holder the lease names, empty when the role was given up.
func (s *leaseSUT) Holder() string {
	holder, _, err := s.record.Get(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return string(holder)
}

func leaseTimes() store.LeaseTimes {
	return store.LeaseTimes{Duration: testLeaseDuration, RetryPeriod: testRetryPeriod}
}

// leaseRecord is a lease in memory: every write gives it a new tag, and a
// write made from an old copy is refused.
type leaseRecord struct {
	lock   sync.Mutex
	holder []byte
	writes int
}

var errOldCopy = fmt.Errorf("%w: the lease changed since it was read", store.ErrConflict)

func (r *leaseRecord) Get(context.Context) (holder []byte, tag string, err error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.holder, r.tag(), nil
}

func (r *leaseRecord) Put(ctx context.Context, holder []byte, tag string) (string, error) {
	// A write whose caller gave up does not happen, as over a network.
	if err := ctx.Err(); err != nil {
		return "", err
	}
	r.lock.Lock()
	defer r.lock.Unlock()
	if tag != r.tag() {
		return "", errOldCopy
	}
	r.holder = holder
	r.writes++
	return r.tag(), nil
}

// tag is empty before the first write.
func (r *leaseRecord) tag() string {
	if r.writes == 0 {
		return ""
	}
	return strconv.Itoa(r.writes)
}

// leaseLink is one process's way to the lease: it passes every call on
// until it is cut, counts the reads, can fail or lose writes, and keeps
// the failures reported to its process.
type leaseLink struct {
	record     *leaseRecord
	down       atomic.Bool
	failWrites atomic.Bool
	lose       atomic.Int32
	reads      atomic.Int32
	slow       atomic.Bool

	lock    sync.Mutex
	reports []error
}

var (
	errCut         = errors.New("the link to the lease is cut")
	errWriteFailed = errors.New("the lease write failed")
	errLost        = fmt.Errorf("%w: another process wrote first", store.ErrConflict)
)

func (l *leaseLink) report(err error) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.reports = append(l.reports, err)
}

func (l *leaseLink) reported() []error {
	l.lock.Lock()
	defer l.lock.Unlock()
	return slices.Clone(l.reports)
}

func (l *leaseLink) Get(ctx context.Context) (holder []byte, tag string, err error) {
	l.reads.Add(1)
	if l.down.Load() {
		// Each failure reads differently, as a service's answer that names
		// its request does.
		return nil, "", fmt.Errorf("%w: call %d", errCut, l.reads.Load())
	}
	return l.record.Get(ctx)
}

func (l *leaseLink) Put(ctx context.Context, holder []byte, tag string) (string, error) {
	switch {
	case l.down.Load():
		return "", errCut
	case l.failWrites.Load():
		return "", errWriteFailed
	case l.lose.Add(-1) >= 0:
		return "", errLost
	case l.slow.Load():
		<-ctx.Done()
		return "", ctx.Err()
	}
	return l.record.Put(ctx, holder, tag)
}
