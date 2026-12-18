package s3_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/s3test"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/sigv4"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The S3 store, against a fake S3 service that runs inside the test: the
// state in one object written with conditional writes, the proposer role
// in a lease object next to it, and changes found by reading every so
// often (store decision 29).
var _ = Describe("The S3 store", onFakeClock(), func() {
	storetest.ItKeepsTheStorePromises(func() storetest.Subject {
		sut := forS3()
		sut.StartAtRing(8, "r-0", "r-1", "r-2")
		return storetest.Subject{Store: sut.Process(), SecondProcess: sut.Process()}
	})

	Context("over a bucket in memory, with no network", func() {
		storetest.ItKeepsTheStorePromises(func() storetest.Subject {
			sut := forS3InMemory()
			sut.StartAtRing(8, "r-0", "r-1", "r-2")
			return storetest.Subject{Store: sut.Process(), SecondProcess: sut.Process()}
		})
	})

	Context("with no ring written yet", func() {
		var sut *s3SUT
		BeforeEach(func() { sut = forS3() })

		It("reads an empty state, and writes the first ring", func() {
			Expect(sut.Read()).To(Equal(store.State{}))
			sut.StartAtRing(1, "r-0")
			Expect(sut.Read()).To(Equal(store.State{Current: 1, Receivers: []string{"r-0"}, Shards: 64}))
		})

		It("lets only one of two processes write the first ring", func() {
			first, second := sut.Process(), sut.Process()
			Expect(sut.TryProposeFirstRingIn(first, "r-0")).To(Succeed())
			Expect(sut.TryProposeFirstRingIn(second, "r-0")).To(MatchError(store.ErrConflict))
		})

		It("keeps the state as JSON, at the path it was given", func() {
			sut.StartAtRing(1, "r-0")
			Expect(sut.StoredState()).To(MatchJSON(`{"current":1,"receivers":["r-0"],"next":0,"next_receivers":null,"shards":64,"next_shards":0}`))
		})
	})

	Context("when the service may ignore conditional writes", func() {
		var sut *s3SUT
		BeforeEach(func() { sut = forS3() })

		It("writes nothing to a service that ignores If-Match and If-None-Match, as its every write would be blind", func() {
			sut.IgnoreConditions()
			Expect(sut.TryProposeFirstRingIn(sut.Process(), "r-0")).To(MatchError(s3.ErrNoConditionalWrites))
			Expect(sut.StateWasWritten()).To(BeFalse())
		})

		It("checks with an object of its own, next to the state", func() {
			sut.StartAtRing(1, "r-0")
			Expect(sut.CheckObjectWasWritten()).To(BeTrue())
		})

		It("puts a condition on every write of the check, so a bucket policy that refuses writes with none lets it through", func() {
			Expect(sut.TryProposeFirstRingIn(sut.ProcessUnderConditionsPolicy(), "r-0")).To(Succeed())
			Expect(sut.TryProposeFirstRingIn(sut.ProcessUnderConditionsPolicy(), "r-0")).To(MatchError(store.ErrConflict))
		})

		It("writes nothing when a write of the check that must be refused fails for another reason", func() {
			Expect(sut.TryProposeFirstRingIn(sut.ProcessWhoseIfMatchWritesFail(), "r-0")).To(MatchError(ContainSubstring("503")))
			Expect(sut.StateWasWritten()).To(BeFalse())
		})

		It("writes nothing when the check file cannot be made", func() {
			sut.RefuseNextConditionalWrites(1, http.StatusServiceUnavailable)
			Expect(sut.TryProposeFirstRingIn(sut.Process(), "r-0")).To(MatchError(s3.ErrAnswer))
			Expect(sut.StateWasWritten()).To(BeFalse())
		})

		It("writes nothing when the check cannot be made", func() {
			sut.FailEveryCall()
			Expect(sut.TryProposeFirstRingIn(sut.Process(), "r-0")).To(MatchError(s3.ErrAnswer))
			sut.AnswerAgain()
			Expect(sut.StateWasWritten()).To(BeFalse())
		})
	})

	Context("when a write races another", func() {
		var sut *s3SUT
		BeforeEach(func() {
			sut = forS3()
			sut.StartAtRing(1, "r-0")
		})

		It("counts a 409, a write that raced a delete, as a conflict, so the caller reads again", func() {
			sut.RefuseNextConditionalWrites(1, http.StatusConflict)
			Expect(sut.TryProposeFrom(sut.Read(), "r-0", "r-1")).To(MatchError(store.ErrConflict))
		})

		It("counts a 404 on a write, the state deleted since it was read, as a conflict", func() {
			sut.RefuseNextConditionalWrites(1, http.StatusNotFound)
			Expect(sut.TryProposeFrom(sut.Read(), "r-0", "r-1")).To(MatchError(store.ErrConflict))
		})

		It("gives any other refusal as the service's answer, never a conflict", func() {
			sut.RefuseNextConditionalWrites(1, http.StatusForbidden)
			err := sut.TryProposeFrom(sut.Read(), "r-0", "r-1")
			Expect(err).To(MatchError(s3.ErrAnswer))
			Expect(err).To(MatchError(ContainSubstring("403")))
		})

		It("counts a missing bucket as the service's answer, not as no ring yet or a conflict, so a wrong bucket name shows", func() {
			Expect(sut.TryReadIn(sut.ProcessOfAnotherBucket())).To(MatchError(s3.ErrAnswer))
			Expect(sut.TryProposeFirstRingIn(sut.ProcessOfAnotherBucket(), "r-0")).To(MatchError(s3.ErrAnswer))
		})

		It("refuses an answer with no ETag, as its next write would have no condition to rest on", func() {
			Expect(sut.TryReadIn(sut.ProcessWithoutETags())).To(MatchError(s3.ErrAnswer))
			Expect(sut.TryProposeFrom(sut.Read(), "r-0", "r-1")).To(Succeed())
		})

		It("refuses a step that is neither a proposal nor a commit before it calls the service", func() {
			Expect(sut.TrySwap(store.State{Current: 1}, store.State{Current: 3})).To(MatchError(store.ErrNotAStep))
		})
	})

	Context("with a state it cannot read", func() {
		var sut *s3SUT
		BeforeEach(func() { sut = forS3() })

		It("refuses a state that is not JSON, rather than guess a ring", func() {
			sut.WriteStateByHand(`current: 8`)
			Expect(sut.TryRead()).To(MatchError(s3.ErrUnreadable))
		})

		It("refuses a version that is not a number", func() {
			sut.WriteStateByHand(`{"current":"eight","receivers":["r-0"],"next":0,"next_receivers":null}`)
			Expect(sut.TryRead()).To(MatchError(s3.ErrUnreadable))
		})

		It("refuses a state with fields missing, as an empty object would read as no ring at all", func() {
			sut.WriteStateByHand(`{"receivers":["r-0"]}`)
			Expect(sut.TryRead()).To(MatchError(s3.ErrUnreadable))
		})

		It("reads a state with no shard count as shard count 0", func() {
			sut.WriteStateByHand(`{"current":8,"receivers":["r-0"],"next":0,"next_receivers":null}`)
			Expect(sut.TryRead()).To(Succeed())
		})

		It("refuses a state far larger than any ring, rather than read it all", func() {
			sut.WriteStateByHand(`{"current":8,"receivers":["` + strings.Repeat("r", 5<<20) + `"],"next":0,"next_receivers":null}`)
			Expect(sut.TryRead()).To(MatchError(s3.ErrTooLarge))
		})

		It("refuses to write over it", func() {
			sut.WriteStateByHand(`{"receivers":["r-0"]}`)
			Expect(sut.TrySwap(store.State{}, store.State{Next: 1, NextReceivers: []string{"r-0"}, NextShards: 64})).To(MatchError(s3.ErrUnreadable))
		})

		It("refuses to start a watch on it", func() {
			sut.WriteStateByHand(`current: 8`)
			Expect(sut.TryWatch()).To(MatchError(s3.ErrUnreadable))
		})
	})

	Context("when the service fails", func() {
		var sut *s3SUT
		BeforeEach(func() {
			sut = forS3()
			sut.StartAtRing(1, "r-0")
		})

		It("gives the service's answer, never a state or a guess", func() {
			sut.FailEveryCall()
			Expect(sut.TryRead()).To(MatchError(ContainSubstring("503")))
			Expect(sut.TryProposeFrom(store.State{Current: 1, Receivers: []string{"r-0"}, Shards: 64}, "r-1")).To(MatchError(s3.ErrAnswer))
			Expect(sut.TryWatch()).To(MatchError(s3.ErrAnswer))
		})

		It("gives the error of a service it cannot reach", func() {
			process := sut.UnreachableProcess()
			_, err := process.Read(context.Background())
			Expect(err).To(MatchError(errUnreachable))
			Expect(process.Swap(context.Background(), store.State{}, store.State{Next: 1})).To(MatchError(errUnreachable))
		})

		It("gives the error of an answer cut off midway", func() {
			_, err := sut.ProcessWithAnswersCutOff().Read(context.Background())
			Expect(err).To(MatchError(io.ErrUnexpectedEOF))
		})

		It("gives the error of keys it cannot get, and calls nothing", func() {
			process := sut.ProcessWithoutKeys()
			_, err := process.Read(context.Background())
			Expect(err).To(MatchError(errNoKeys))
		})
	})

	Context("watching", func() {
		var sut *s3SUT
		BeforeEach(func() {
			sut = forS3()
			sut.StartAtRing(1, "r-0")
		})

		It("sees a change no process of its own made, as it reads the state again and again", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.WriteStateByHand(`{"current":2,"receivers":["r-1"],"next":0,"next_receivers":null,"shards":64}`)
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(2))))
		})

		It("reads a write of its own process at once, without waiting for its next read", func() {
			process := sut.ProcessReadingHourly()
			watch := sut.WatchIn(process)
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.ProposeIn(process, "r-0", "r-1")
			Eventually(watch).Should(Receive(HaveField("Next", ring.Version(2))))
		})

		It("keeps reading after reads fail, so the sender still gets the new ring", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.FailEveryCall()
			sut.WriteStateByHand(`{"current":2,"receivers":["r-1"],"next":0,"next_receivers":null,"shards":64}`)
			sut.WaitForCalls(2)
			sut.AnswerAgain()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(2))))
		})

		It("skips a state it cannot read, and sends the next good one", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.WriteStateByHand(`current: 2`)
			sut.WaitForCalls(2)
			sut.WriteStateByHand(`{"current":2,"receivers":["r-1"],"next":0,"next_receivers":null,"shards":64}`)
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(2))))
		})

		It("keeps only the newest state for a watcher that does not keep up", func() {
			watch := sut.Watch()
			sut.WriteStateByHand(`{"current":2,"receivers":["r-1"],"next":0,"next_receivers":null,"shards":64}`)
			sut.WaitForCalls(3)
			Expect(watch).To(Receive(HaveField("Current", ring.Version(2))))
		})

		It("sends nothing while the state does not change", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.WaitForCalls(3)
			Expect(watch).NotTo(Receive())
		})

		It("sends nothing when the state is written again unchanged", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.WriteStateByHand(`{"current":1,"receivers":["r-0"],"next":0,"next_receivers":null,"shards":64}`)
			sut.WaitForCalls(3)
			Expect(watch).NotTo(Receive())
		})
	})

	Context("holding the proposer role", func() {
		var sut *s3SUT
		BeforeEach(func() { sut = forS3() })

		It("keeps the lease next to the state, named for it", func() {
			sut.BecomeProposer(sut.Process())
			Expect(sut.LeaseHolder()).NotTo(BeEmpty())
		})

		It("learns it lost the role when another process took the lease", func() {
			held := sut.BecomeProposer(sut.Process())
			sut.GiveTheLeaseToSomeoneElse()
			Eventually(held.Done()).Should(BeClosed())
		})

		It("learns it lost the role when it cannot renew the lease", func() {
			held := sut.BecomeProposer(sut.Process())
			sut.FailEveryCall()
			Eventually(held.Done()).Should(BeClosed())
		})

		It("learns it lost the role before another process could take the lease, when a renewal's answer never comes", func() {
			holder, taker := sut.Process(), sut.Process()
			held := sut.BecomeProposer(holder)
			sut.Stall(holder)
			Eventually(sut.StartBecomingProposer(taker)).WithTimeout(5 * time.Second).Should(BeClosed())
			Expect(held.Done()).To(BeClosed())
		})

		It("does not hold the role when the service answers a lease write with no ETag, as the next renewal would have no condition to rest on", func() {
			holds := sut.StartBecomingProposer(sut.ProcessWithoutETagsOnWrites())
			Consistently(holds).WithTimeout(10 * testLease().RetryPeriod).ShouldNot(BeClosed())
		})

		It("has given the lease up by the time it tells the holder the role ended", func() {
			held, resign := sut.BecomeProposerUntilResigned(sut.Process())
			resign()
			Eventually(held.Done()).Should(BeClosed())
			Expect(sut.LeaseHolder()).To(BeEmpty())
		})

		It("passes the role on once a holder that died stops renewing the lease, as timed on the taker's own clock", func() {
			first, second := sut.Process(), sut.Process()
			sut.BecomeProposer(first)
			sut.Kill(first)
			waiting := sut.StartBecomingProposer(second)
			Consistently(waiting).ShouldNot(BeClosed())
			Eventually(waiting).WithTimeout(5 * time.Second).Should(BeClosed())
		})

		It("takes a lease it cannot read once it stops changing, as a broken lease must not stop ring changes for good", func() {
			sut.WriteLeaseByHand("not a lease")
			Eventually(sut.StartBecomingProposer(sut.Process())).WithTimeout(5 * time.Second).Should(BeClosed())
		})

		It("keeps trying while the service fails, and takes the role once it answers", func() {
			sut.FailEveryCall()
			waiting := sut.StartBecomingProposer(sut.Process())
			sut.WaitForCalls(2)
			sut.AnswerAgain()
			Eventually(waiting).Should(BeClosed())
		})
	})

	Context("being made", func() {
		var sut *s3SUT
		BeforeEach(func() { sut = forS3() })

		It("refuses times where the holder could not renew the lease before it ends, or a watch that never reads", func() {
			Expect(sut.TryMakeWithTimes(s3.LeaseTimes{Duration: time.Second}, time.Second)).To(MatchError(s3.ErrTimes))
			Expect(sut.TryMakeWithTimes(s3.LeaseTimes{Duration: time.Second, RetryPeriod: time.Second}, time.Second)).To(MatchError(s3.ErrTimes))
			Expect(sut.TryMakeWithTimes(s3.LeaseTimes{Duration: time.Second, RetryPeriod: time.Millisecond}, 0)).To(MatchError(s3.ErrTimes))
		})

		It("refuses a path that is not a JSON file in the bucket", func() {
			for _, path := range []string{"", "latency", "/rings/latency.json", "rings/latency.json/", strings.Repeat("r", 1011) + ".json"} {
				Expect(s3.CheckPath(path)).To(MatchError(s3.ErrPath), path)
				Expect(sut.TryMakeAt(path)).To(MatchError(s3.ErrPath), path)
			}
			Expect(s3.CheckPath("rings/team-a/latency.json")).To(Succeed())
			Expect(s3.CheckPath(strings.Repeat("r", 1010) + ".json")).To(Succeed())
		})

		It("refuses a path that is another ring's lease or check file, which that ring would write over", func() {
			for _, path := range []string{"rings/latency.proposer.json", "rings/latency.check.json"} {
				Expect(s3.CheckPath(path)).To(MatchError(s3.ErrPath), path)
			}
		})

		It("refuses an endpoint that is not an http or https address", func() {
			for _, endpoint := range []string{"minio:9000", "ftp://minio", "http://", "http://minio:9000?x=1", "http://%zz"} {
				Expect(s3.CheckEndpoint(endpoint)).To(MatchError(s3.ErrEndpoint), endpoint)
				Expect(sut.TryMakeWithEndpoint(endpoint)).To(MatchError(s3.ErrEndpoint), endpoint)
			}
			Expect(s3.CheckEndpoint("")).To(Succeed())
		})
	})

	Context("addressing the bucket", func() {
		var sut *s3SUT
		BeforeEach(func() { sut = forS3() })

		It("calls AWS in the bucket's region when no endpoint is given, with the bucket in the host name", func() {
			Expect(sut.AddressCalled(s3.Bucket{Region: "eu-central-1", Name: "ring-store"})).
				To(Equal("https://ring-store.s3.eu-central-1.amazonaws.com/rings/team-a/latency.json"))
		})

		It("puts the bucket in the host name of another service's endpoint", func() {
			Expect(sut.AddressCalled(s3.Bucket{Endpoint: "https://storage.example.com", Region: "auto", Name: "ring-store"})).
				To(Equal("https://ring-store.storage.example.com/rings/team-a/latency.json"))
		})

		It("puts the bucket in the path when asked, as MinIO needs, after the endpoint's own path", func() {
			Expect(sut.AddressCalled(s3.Bucket{Endpoint: "http://minio:9000/base/", Region: "us-east-1", Name: "ring-store", PathStyle: true})).
				To(Equal("http://minio:9000/base/ring-store/rings/team-a/latency.json"))
		})

		It("signs for the bucket's region and for S3", func() {
			Expect(sut.AuthorizationCalled(s3.Bucket{Region: "eu-central-1", Name: "ring-store"})).
				To(MatchRegexp(`^AWS4-HMAC-SHA256 Credential=test-key/\d{8}/eu-central-1/s3/aws4_request, `))
		})
	})
})

// The bucket, the keys and the paths every test uses.
const (
	bucket    = "ring-store"
	keyID     = "test-key"
	statePath = "rings/team-a/latency.json"
	leasePath = "rings/team-a/latency.proposer.json"
	checkPath = "rings/team-a/latency.check.json"
)

var (
	errUnreachable = errors.New("the network is down")
	errNoKeys      = errors.New("no keys to sign with")
)

type s3SUT struct {
	server *s3test.Server
	// inMemory, when set, is the bucket every process uses directly, in
	// place of the server.
	inMemory *s3test.Objects
	// writer is the process StartAtRing wrote with: it has checked the
	// service's conditional writes already.
	writer *s3.Store
	// links are the processes' own networks, so a test can cut one.
	links map[*s3.Store]*link
}

// forS3 makes an S3 service of its own, with one empty bucket, that each
// process reaches in memory over a link of its own.
func forS3() *s3SUT {
	server := s3test.New(bucket, keyID, "")
	return &s3SUT{server: server, links: map[*s3.Store]*link{}}
}

// testLease is short, so a test of a lost lease waits a few renewals of
// 20 milliseconds and a lease of 300, not of 2 and 15 seconds; a watch
// reads every 20 milliseconds.
func testLease() s3.LeaseTimes {
	return s3.LeaseTimes{Duration: 300 * time.Millisecond, RetryPeriod: 20 * time.Millisecond}
}

const testReadEvery = 20 * time.Millisecond

func (s *s3SUT) bucket() s3.Bucket {
	return s3.Bucket{Endpoint: s.server.URL(), Region: "us-east-1", Name: bucket, PathStyle: true}
}

func fixedKeys(context.Context) (sigv4.Keys, error) {
	return sigv4.Keys{ID: keyID, Secret: "test-secret"}, nil
}

// forS3InMemory has every process use one bucket in memory, with no
// service and no network.
func forS3InMemory() *s3SUT {
	return &s3SUT{inMemory: s3test.NewObjects(), links: map[*s3.Store]*link{}}
}

// Process is one sender's view of the store, over a network of its own.
func (s *s3SUT) Process() *s3.Store {
	if s.inMemory != nil {
		process, err := s3.New(s.inMemory, statePath, testLease(), testReadEvery)
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		return process
	}
	return s.processOver(&link{}, s.bucket())
}

// UnreachableProcess is a process whose network is down.
func (s *s3SUT) UnreachableProcess() *s3.Store {
	process := s.Process()
	s.Kill(process)
	return process
}

// ProcessWithoutKeys is a process that cannot get keys to sign with.
func (s *s3SUT) ProcessWithoutKeys() *s3.Store {
	noKeys := func(context.Context) (sigv4.Keys, error) { return sigv4.Keys{}, errNoKeys }
	process, err := newStore(&http.Client{Transport: &link{service: s.server}}, s.bucket(), statePath, noKeys, testLease(), testReadEvery)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return process
}

// ProcessWithAnswersCutOff is a process whose every answer breaks off
// in its body.
func (s *s3SUT) ProcessWithAnswersCutOff() *s3.Store {
	process, err := newStore(&http.Client{Transport: cutOff{}}, s.bucket(), statePath, fixedKeys, testLease(), testReadEvery)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return process
}

// Kill cuts process's network, as a sender that dies stops calling: it
// lets go of nothing.
func (s *s3SUT) Kill(process *s3.Store) { s.links[process].down.Store(true) }

func (s *s3SUT) TryMakeWithTimes(lease s3.LeaseTimes, readEvery time.Duration) error {
	_, err := newStore(http.DefaultClient, s.bucket(), statePath, fixedKeys, lease, readEvery)
	return err
}

// ProcessUnderConditionsPolicy is a process whose bucket refuses, with
// 403, every write with no condition, as the README's policy does.
func (s *s3SUT) ProcessUnderConditionsPolicy() *s3.Store {
	return s.processOver(&link{refuseUnconditional: true}, s.bucket())
}

// ProcessWhoseIfMatchWritesFail is a process whose writes with If-Match
// the service answers with 503.
func (s *s3SUT) ProcessWhoseIfMatchWritesFail() *s3.Store {
	return s.processOver(&link{failIfMatch: true}, s.bucket())
}

// ProcessOfAnotherBucket is a process whose bucket the service does not
// have.
func (s *s3SUT) ProcessOfAnotherBucket() *s3.Store {
	where := s.bucket()
	where.Name = "no-such-bucket"
	return s.processOver(&link{}, where)
}

// ProcessWithoutETags is a process whose answers lose their ETag on the
// way, as behind a proxy that drops it.
func (s *s3SUT) ProcessWithoutETags() *s3.Store {
	return s.processOver(&link{dropETags: true}, s.bucket())
}

// ProcessWithoutETagsOnWrites is a process whose service answers its
// writes with no ETag, though its reads with one.
func (s *s3SUT) ProcessWithoutETagsOnWrites() *s3.Store {
	return s.processOver(&link{dropWriteETags: true}, s.bucket())
}

func (s *s3SUT) processOver(network *link, where s3.Bucket) *s3.Store {
	network.service = s.server
	process, err := newStore(&http.Client{Transport: network}, where, statePath, fixedKeys, testLease(), testReadEvery)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	s.links[process] = network
	return process
}

// Stall makes every call of process wait until it is given up, as a
// service that stores a write but whose answer never comes back.
func (s *s3SUT) Stall(process *s3.Store) { s.links[process].stalled.Store(true) }

func (s *s3SUT) TryMakeAt(path string) error {
	_, err := newStore(http.DefaultClient, s.bucket(), path, fixedKeys, testLease(), testReadEvery)
	return err
}

func (s *s3SUT) TryMakeWithEndpoint(endpoint string) error {
	where := s.bucket()
	where.Endpoint = endpoint
	_, err := newStore(http.DefaultClient, where, statePath, fixedKeys, testLease(), testReadEvery)
	return err
}

// StartAtRing writes rings one by one up to version with receivers, as
// a store's history would, so the versions only go up.
func (s *s3SUT) StartAtRing(version ring.Version, receivers ...string) {
	writer := s.Process()
	s.writer = writer
	for {
		from, err := writer.Read(context.Background())
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		if from.Current == version {
			return
		}
		list := receivers
		if from.Current+1 < version {
			list = []string{fmt.Sprintf("setup-%d", from.Current)}
		}
		proposed, err := store.Propose(from, list, 64)
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		Expect(writer.Swap(context.Background(), from, proposed)).WithOffset(1).To(Succeed())
		fenced := map[string]ring.Version{}
		for _, receiver := range from.Receivers {
			fenced[receiver] = proposed.Next
		}
		committed, err := store.Commit(proposed, fenced, nil)
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		Expect(writer.Swap(context.Background(), proposed, committed)).WithOffset(1).To(Succeed())
	}
}

func (s *s3SUT) TryProposeFirstRingIn(process *s3.Store, receivers ...string) error {
	to, err := store.Propose(store.State{}, receivers, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return process.Swap(context.Background(), store.State{}, to)
}

// TryProposeFrom proposes through the process that started the ring, so
// the call is the proposal alone.
func (s *s3SUT) TryProposeFrom(from store.State, receivers ...string) error {
	to, err := store.Propose(from, receivers, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return s.writer.Swap(context.Background(), from, to)
}

func (s *s3SUT) TrySwap(from, to store.State) error {
	return s.Process().Swap(context.Background(), from, to)
}

func (s *s3SUT) TryRead() error { return s.TryReadIn(s.Process()) }

func (s *s3SUT) TryReadIn(process *s3.Store) error {
	_, err := process.Read(context.Background())
	return err
}

func (s *s3SUT) Read() store.State {
	state, err := s.Process().Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return state
}

func (s *s3SUT) StoredState() string {
	body, _ := s.server.Object(statePath)
	return string(body)
}

func (s *s3SUT) StateWasWritten() bool {
	_, ok := s.server.Object(statePath)
	return ok
}

func (s *s3SUT) CheckObjectWasWritten() bool {
	_, ok := s.server.Object(checkPath)
	return ok
}

// WriteStateByHand writes the state as someone editing the bucket by hand
// would: blindly.
func (s *s3SUT) WriteStateByHand(body string) { s.server.Write(statePath, []byte(body)) }

func (s *s3SUT) WriteLeaseByHand(body string) { s.server.Write(leasePath, []byte(body)) }

func (s *s3SUT) GiveTheLeaseToSomeoneElse() {
	s.WriteLeaseByHand("someone-else\n99\n")
}

// LeaseHolder is the token of the process that holds the lease, empty
// when it was given up.
func (s *s3SUT) LeaseHolder() string {
	body, ok := s.server.Object(leasePath)
	Expect(ok).WithOffset(1).To(BeTrue())
	holder, _, _ := strings.Cut(string(body), "\n")
	return holder
}

func (s *s3SUT) IgnoreConditions() { s.server.IgnoreConditions() }

func (s *s3SUT) RefuseNextConditionalWrites(n, status int) {
	s.server.RefuseNextConditionalWrites(n, status)
}

func (s *s3SUT) FailEveryCall() { s.server.Fail() }

func (s *s3SUT) AnswerAgain() { s.server.Recover() }

// WaitForCalls waits until the service has had n more calls, answered or
// not.
func (s *s3SUT) WaitForCalls(n int64) {
	from := s.server.Calls()
	Eventually(s.server.Calls).WithOffset(1).Should(BeNumerically(">=", from+n))
}

func (s *s3SUT) TryWatch() error {
	ctx, stop := context.WithCancel(context.Background())
	DeferCleanup(stop)
	_, err := s.Process().Watch(ctx)
	return err
}

func (s *s3SUT) Watch() <-chan store.State { return s.WatchIn(s.Process()) }

func (s *s3SUT) WatchIn(process *s3.Store) <-chan store.State {
	ctx, stop := context.WithCancel(context.Background())
	DeferCleanup(stop)
	watch, err := process.Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return watch
}

// ProcessReadingHourly is a process whose watches read the state on their
// own only once an hour.
func (s *s3SUT) ProcessReadingHourly() *s3.Store {
	process, err := newStore(&http.Client{Transport: &link{service: s.server}}, s.bucket(), statePath, fixedKeys, testLease(), time.Hour)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return process
}

// ProposeIn reads and proposes receivers through process.
func (s *s3SUT) ProposeIn(process *s3.Store, receivers ...string) {
	from, err := process.Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	to, err := store.Propose(from, receivers, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(process.Swap(context.Background(), from, to)).WithOffset(1).To(Succeed())
}

// BecomeProposer waits until process holds the role.
func (s *s3SUT) BecomeProposer(process *s3.Store) context.Context {
	held, _ := s.BecomeProposerUntilResigned(process)
	return held
}

// BecomeProposerUntilResigned waits until process holds the role, and
// gives the function that resigns it.
func (s *s3SUT) BecomeProposerUntilResigned(process *s3.Store) (context.Context, context.CancelFunc) {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	held, err := process.BecomeProposer(ctx, func(error) {})
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return held, resign
}

// StartBecomingProposer waits for the role in the background; the channel
// closes once process holds it.
func (s *s3SUT) StartBecomingProposer(process *s3.Store) <-chan struct{} {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	holds := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		if _, err := process.BecomeProposer(ctx, func(error) {}); err == nil {
			close(holds)
		}
	}()
	return holds
}

// AddressCalled is the address a store for where calls to read the state.
func (s *s3SUT) AddressCalled(where s3.Bucket) string {
	return s.firstCall(where).URL.String()
}

// AuthorizationCalled is the Authorization header of that call.
func (s *s3SUT) AuthorizationCalled(where s3.Bucket) string {
	return s.firstCall(where).Header.Get("Authorization")
}

// firstCall reads the state through a network that records each call and
// answers that the object does not exist.
func (s *s3SUT) firstCall(where s3.Bucket) *http.Request {
	recorder := &recorder{}
	process, err := newStore(&http.Client{Transport: recorder}, where, statePath, fixedKeys, testLease(), testReadEvery)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	_, err = process.Read(context.Background())
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return recorder.first()
}

// link is one process's network: it carries calls until it is cut, or
// stalls after passing each call on. It can also act as a bucket policy
// that refuses writes with no condition, fail writes with If-Match, or
// lose the ETag of each answer.
type link struct {
	// service answers every call that gets through, in memory.
	service             http.RoundTripper
	down, stalled       atomic.Bool
	refuseUnconditional bool
	failIfMatch         bool
	dropETags           bool
	dropWriteETags      bool
}

func (l *link) RoundTrip(r *http.Request) (*http.Response, error) {
	if l.down.Load() {
		return nil, errUnreachable
	}
	if l.refuseUnconditional && r.Method == http.MethodPut && r.Header.Get("If-Match") == "" && r.Header.Get("If-None-Match") == "" {
		return &http.Response{StatusCode: http.StatusForbidden, Body: io.NopCloser(strings.NewReader("AccessDenied")), Request: r}, nil
	}
	if l.failIfMatch && r.Method == http.MethodPut && r.Header.Get("If-Match") != "" {
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("SlowDown")), Request: r}, nil
	}
	answer, err := l.service.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	if l.dropETags || l.dropWriteETags && r.Method == http.MethodPut {
		answer.Header.Del("ETag")
	}
	if l.stalled.Load() {
		_ = answer.Body.Close()
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return answer, nil
}

// cutOff answers 200 with a body that breaks off.
type cutOff struct{}

func (cutOff) RoundTrip(call *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(io.MultiReader(strings.NewReader("{"), brokenReader{})), Request: call}, nil
}

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

// recorder keeps each call and answers 404, as S3 does for no object.
type recorder struct {
	lock  sync.Mutex
	calls []*http.Request
}

func (r *recorder) RoundTrip(call *http.Request) (*http.Response, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.calls = append(r.calls, call)
	return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(bytes.NewReader(nil)), Request: call}, nil
}

func (r *recorder) first() *http.Request {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.calls[0]
}

// newStore is the store at path in where, over a real Service calling
// through client.
func newStore(client *http.Client, where s3.Bucket, path string, keys func(context.Context) (sigv4.Keys, error),
	lease s3.LeaseTimes, readEvery time.Duration,
) (*s3.Store, error) {
	service, err := s3.NewService(client, where, keys)
	if err != nil {
		return nil, err
	}
	return s3.New(service, path, lease, readEvery)
}
