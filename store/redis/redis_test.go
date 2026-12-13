package redis_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/redis"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest"
	goredis "github.com/redis/go-redis/v9"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The Redis store, against miniredis, a Redis written in Go that runs
// inside the test: the state in one hash, the proposer role in one key
// that expires, and changes told on one channel.
var _ = Describe("The Redis store", func() {
	storetest.ItKeepsTheStorePromises(func() storetest.Subject {
		sut := forRedis()
		sut.StartAtRing(8, "r-0", "r-1", "r-2")
		return storetest.Subject{Store: sut.Process(), SecondProcess: sut.Process()}
	})

	Context("with no ring written yet", func() {
		var sut *redisSUT
		BeforeEach(func() { sut = forRedis() })

		It("reads an empty state, and writes the first ring", func() {
			Expect(sut.Read()).To(Equal(store.State{}))
			sut.StartAtRing(1, "r-0")
			Expect(sut.Read()).To(Equal(store.State{Current: 1, Receivers: []string{"r-0"}, Shards: 64}))
		})

		It("lets only one of two processes write the first ring", func() {
			first, second := sut.Process(), sut.Process()
			to, err := store.Propose(store.State{}, []string{"r-0"}, 64)
			Expect(err).NotTo(HaveOccurred())
			Expect(first.Swap(context.Background(), store.State{}, to)).To(Succeed())
			Expect(second.Swap(context.Background(), store.State{}, to)).To(MatchError(store.ErrConflict))
		})
	})

	Context("with a state it cannot read", func() {
		var sut *redisSUT
		BeforeEach(func() { sut = forRedis() })

		It("refuses a version that is not a number, rather than guess a ring", func() {
			sut.WriteStateByHand("current", "eight", "next", "0", "receivers", `["r-0"]`, "next_receivers", "null")
			Expect(sut.TryRead()).To(MatchError(redis.ErrUnreadable))
		})

		It("refuses a list of receivers that is not a list", func() {
			sut.WriteStateByHand("current", "8", "next", "0", "receivers", "r-0", "next_receivers", "null")
			Expect(sut.TryRead()).To(MatchError(redis.ErrUnreadable))
		})

		It("refuses a shard count that is not a number", func() {
			sut.WriteStateByHand("current", "8", "next", "0", "receivers", `["r-0"]`, "next_receivers", "null", "shards", "many")
			Expect(sut.TryRead()).To(MatchError(redis.ErrUnreadable))
		})

		It("reads a state an older build wrote, with no shard count, as shard count 0", func() {
			sut.WriteStateByHand("current", "8", "next", "0", "receivers", `["r-0"]`, "next_receivers", "null")
			Expect(sut.TryRead()).To(Succeed())
		})

		It("refuses a state with fields missing", func() {
			sut.WriteStateByHand("receivers", `["r-0"]`)
			Expect(sut.TryRead()).To(MatchError(redis.ErrUnreadable))
		})

		It("refuses to start a watch on it", func() {
			sut.WriteStateByHand("current", "eight")
			Expect(sut.TryWatch()).To(MatchError(redis.ErrUnreadable))
		})
	})

	Context("when Redis may answer before a write is on its disk", func() {
		var sut *redisSUT
		BeforeEach(func() { sut = forRedis() })

		It("writes nothing when Redis syncs its append-only file only once a second, as other senders would see a write a restart can lose", func() {
			sut.SyncOnceASecond()
			Expect(sut.TryProposeFirstRing("r-0")).To(MatchError(redis.ErrNotOnDisk))
			Expect(sut.Read()).To(Equal(store.State{}))
		})

		It("writes nothing when Redis writes no append-only file", func() {
			sut.TurnOffAppendOnlyFile()
			Expect(sut.TryProposeFirstRing("r-0")).To(MatchError(redis.ErrNotOnDisk))
			Expect(sut.Read()).To(Equal(store.State{}))
		})

		It("writes nothing when Redis will not tell how it keeps writes", func() {
			sut.RefuseConfigCommand()
			Expect(sut.TryProposeFirstRing("r-0")).To(MatchError(redis.ErrNotOnDisk))
			Expect(sut.Read()).To(Equal(store.State{}))
		})
	})

	Context("when it cannot reach Redis", func() {
		It("gives Redis's error, never a state or a guess", func() {
			sut := forRedis()
			process := sut.UnreachableProcess()
			_, err := process.Read(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(process.Swap(context.Background(), store.State{}, store.State{Next: 1})).NotTo(Succeed())
			_, err = process.Watch(context.Background())
			Expect(err).To(HaveOccurred())
		})
	})

	Context("watching", func() {
		var sut *redisSUT
		BeforeEach(func() {
			sut = forRedis()
			sut.StartAtRing(1, "r-0")
		})

		It("sees a change whose message it missed, as Redis drops messages while a connection is down", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.WriteStateByHand("current", "2", "next", "0", "receivers", `["r-1"]`, "next_receivers", "null")
			Eventually(watch).WithTimeout(5 * time.Second).Should(Receive(HaveField("Current", ring.Version(2))))
		})

		It("keeps reading after a read fails, so the sender still gets the new ring", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.FailEveryCommand()
			sut.WriteStateByHand("current", "2", "next", "0", "receivers", `["r-1"]`, "next_receivers", "null")
			sut.WaitForFailedReads(2)
			sut.AnswerCommandsAgain()
			Eventually(watch).WithTimeout(5 * time.Second).Should(Receive(HaveField("Current", ring.Version(2))))
		})
	})

	Context("holding the proposer role", func() {
		var sut *redisSUT
		BeforeEach(func() { sut = forRedis() })

		It("learns it lost the role when another process took it", func() {
			held := sut.BecomeProposer(sut.Process())
			sut.GiveTheRoleToSomeoneElse()
			Eventually(held.Done()).WithTimeout(5 * time.Second).Should(BeClosed())
		})

		It("learns it lost the role when it cannot renew it", func() {
			held := sut.BecomeProposer(sut.Process())
			sut.FailEveryCommand()
			Eventually(held.Done()).WithTimeout(5 * time.Second).Should(BeClosed())
		})

		It("has given the role up by the time it tells the holder the role ended, so the client can close", func() {
			held, resign := sut.BecomeProposerUntilResigned(sut.Process())
			resign()
			Eventually(held.Done()).Should(BeClosed())
			Expect(sut.RoleIsFree()).To(BeTrue())
		})

		It("takes the role with a retry period just below its duration", func() {
			Expect(sut.TryBecomeProposerWith(redis.RoleTimes{Duration: time.Second, RetryPeriod: time.Second - time.Millisecond})).To(Succeed())
		})

		It("takes the role of 1 millisecond, the shortest Redis can keep", func() {
			Expect(sut.TryBecomeProposerWith(redis.RoleTimes{Duration: time.Millisecond, RetryPeriod: time.Microsecond})).To(Succeed())
		})

		It("refuses to bid with a retry period of 0, or one as long as the role, as the role would end before a renewal", func() {
			Expect(sut.TryBecomeProposerWith(redis.RoleTimes{Duration: time.Second})).To(MatchError(redis.ErrRoleTimes))
			Expect(sut.TryBecomeProposerWith(redis.RoleTimes{Duration: time.Second, RetryPeriod: time.Second})).To(MatchError(redis.ErrRoleTimes))
			Expect(sut.RoleIsFree()).To(BeTrue())
		})

		It("refuses to bid with a role under 1 millisecond, as Redis keeps a key's time in whole milliseconds", func() {
			Expect(sut.TryBecomeProposerWith(redis.RoleTimes{Duration: 900 * time.Microsecond, RetryPeriod: 100 * time.Microsecond})).To(MatchError(redis.ErrRoleTimes))
			Expect(sut.RoleIsFree()).To(BeTrue())
		})

		It("passes the role on once a holder that died stops renewing it", func() {
			first, second := sut.Process(), sut.Process()
			sut.BecomeProposer(first)
			sut.Kill(first)
			waiting := sut.StartBecomingProposer(second)
			Consistently(waiting).ShouldNot(BeClosed())
			sut.LetTheRoleExpire()
			Eventually(waiting).WithTimeout(5 * time.Second).Should(BeClosed())
		})
	})
})

// stateKey, roleKey: the keys of a store named latency.
const (
	stateKey = "{latency}:state"
	roleKey  = "{latency}:proposer"
)

type redisSUT struct {
	server *miniredis.Miniredis
	// disk says how Redis keeps writes, as it answers CONFIG, which
	// miniredis lacks.
	disk atomic.Int32
	// clients are the processes' clients, so a test can stop one.
	clients map[*redis.Store]*goredis.Client
	// failedCommands counts the commands refused while every command fails.
	failedCommands chan struct{}
}

// How the Redis under test keeps writes.
const (
	// diskOn has the write in its append-only file before it answers.
	diskOn = iota
	// diskOff writes no append-only file.
	diskOff
	// diskOnceASecond syncs its append-only file once a second, so it
	// answers before a write is on disk.
	diskOnceASecond
	// diskConfigRefused will not answer CONFIG, as some hosted Redis.
	diskConfigRefused
)

// forRedis starts a Redis of its own, which writes to disk at once.
func forRedis() *redisSUT {
	sut := &redisSUT{server: miniredis.RunT(GinkgoT()), failedCommands: make(chan struct{}, 100), clients: map[*redis.Store]*goredis.Client{}}
	// CONFIG GET append*, as Redis answers it; miniredis has no CONFIG.
	err := sut.server.Server().Register("CONFIG", func(peer *server.Peer, _ string, _ []string) {
		appendOnly, sync := "yes", "always"
		switch sut.disk.Load() {
		case diskOn:
		case diskConfigRefused:
			peer.WriteError("ERR unknown command 'CONFIG'")
			return
		case diskOff:
			appendOnly, sync = "no", "everysec"
		case diskOnceASecond:
			sync = "everysec"
		}
		peer.WriteMapLen(2)
		peer.WriteBulk("appendonly")
		peer.WriteBulk(appendOnly)
		peer.WriteBulk("appendfsync")
		peer.WriteBulk(sync)
	})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return sut
}

func (s *redisSUT) TurnOffAppendOnlyFile() { s.disk.Store(diskOff) }

func (s *redisSUT) SyncOnceASecond() { s.disk.Store(diskOnceASecond) }

func (s *redisSUT) RefuseConfigCommand() { s.disk.Store(diskConfigRefused) }

// Process is one sender's view of the store, with its own client.
func (s *redisSUT) Process() *redis.Store {
	client := goredis.NewClient(&goredis.Options{Addr: s.server.Addr()})
	DeferCleanup(func() { _ = client.Close() })
	process := redis.New(client, "latency", roleTimes())
	s.clients[process] = client
	return process
}

// roleTimes are short, so a test of a lost role waits a few renewals of
// 50 milliseconds, not of 2 seconds. The role's key ends only when the
// test moves Redis's clock (LetTheRoleExpire).
func roleTimes() redis.RoleTimes {
	return redis.RoleTimes{Duration: time.Second, RetryPeriod: 50 * time.Millisecond}
}

// TryBecomeProposerWith bids for the role with times, and gives the role
// up at the end of the test.
func (s *redisSUT) TryBecomeProposerWith(times redis.RoleTimes) error {
	client := goredis.NewClient(&goredis.Options{Addr: s.server.Addr()})
	DeferCleanup(func() { _ = client.Close() })
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	_, err := redis.New(client, "latency", times).BecomeProposer(ctx)
	return err
}

// Kill stops process as a sender that dies does: its client goes, and it
// lets go of nothing.
func (s *redisSUT) Kill(process *redis.Store) {
	Expect(s.clients[process].Close()).WithOffset(1).To(Succeed())
}

// UnreachableProcess is a process whose Redis does not answer.
func (s *redisSUT) UnreachableProcess() *redis.Store {
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	DeferCleanup(func() { _ = client.Close() })
	return redis.New(client, "latency", roleTimes())
}

// StartAtRing writes rings one by one up to version with receivers, as
// a store's history would, so the versions only go up.
func (s *redisSUT) StartAtRing(version ring.Version, receivers ...string) {
	writer := s.Process()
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

func (s *redisSUT) TryProposeFirstRing(receivers ...string) error {
	to, err := store.Propose(store.State{}, receivers, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return s.Process().Swap(context.Background(), store.State{}, to)
}

func (s *redisSUT) TryRead() error {
	_, err := s.Process().Read(context.Background())
	return err
}

func (s *redisSUT) Read() store.State {
	state, err := s.Process().Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return state
}

// WriteStateByHand writes the state's fields as someone editing Redis by
// hand would, telling no watcher.
func (s *redisSUT) WriteStateByHand(fieldsAndValues ...string) {
	s.server.HSet(stateKey, fieldsAndValues...)
}

func (s *redisSUT) TryWatch() error {
	_, err := s.Process().Watch(context.Background())
	return err
}

func (s *redisSUT) Watch() <-chan store.State {
	ctx, stop := context.WithCancel(context.Background())
	DeferCleanup(stop)
	watch, err := s.Process().Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return watch
}

// FailEveryCommand makes Redis refuse every command, as a Redis that is
// restarting would, and counts the refusals.
func (s *redisSUT) FailEveryCommand() {
	s.server.Server().SetPreHook(func(peer *server.Peer, _ string, _ ...string) bool {
		select {
		case s.failedCommands <- struct{}{}:
		default:
		}
		peer.WriteError("LOADING Redis is loading the dataset in memory")
		return true
	})
}

func (s *redisSUT) WaitForFailedReads(n int) {
	for range n {
		Eventually(s.failedCommands).WithOffset(1).WithTimeout(5 * time.Second).Should(Receive())
	}
}

func (s *redisSUT) AnswerCommandsAgain() { s.server.Server().SetPreHook(nil) }

// BecomeProposer waits until process holds the role.
func (s *redisSUT) BecomeProposer(process *redis.Store) context.Context {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	held, err := process.BecomeProposer(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return held
}

// BecomeProposerUntilResigned waits until process holds the role, and
// gives the function that resigns it.
func (s *redisSUT) BecomeProposerUntilResigned(process *redis.Store) (context.Context, context.CancelFunc) {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	held, err := process.BecomeProposer(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return held, resign
}

// RoleIsFree says no process holds the role.
func (s *redisSUT) RoleIsFree() bool { return !s.server.Exists(roleKey) }

// StartBecomingProposer waits for the role in the background; the channel
// closes once process holds it.
func (s *redisSUT) StartBecomingProposer(process *redis.Store) <-chan struct{} {
	ctx, resign := context.WithCancel(context.Background())
	DeferCleanup(resign)
	holds := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		if _, err := process.BecomeProposer(ctx); err == nil {
			close(holds)
		}
	}()
	return holds
}

func (s *redisSUT) GiveTheRoleToSomeoneElse() {
	Expect(s.server.Set(roleKey, "someone else")).WithOffset(1).To(Succeed())
}

// LetTheRoleExpire moves Redis's clock past the role's time to live.
func (s *redisSUT) LetTheRoleExpire() { s.server.FastForward(time.Minute) }
