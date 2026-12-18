package folder_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder/chain"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest"
)

// The folder store, on a real folder the test makes: the ring as a chain of
// numbered files, the proposer role as a second chain, and changes found by
// reading every so often (store decision 30).
// A call the folder does not answer waits in the system, where the fake
// clock cannot see it waiting, so its time would never move on: these
// specs run on the real clock.
var _ = Describe("The folder store, on the real clock", func() {
	var sut *folderSUT
	BeforeEach(func() {
		sut = forFolder()
		sut.StartAtRing(3, "r-0")
	})

	It("gives up a call the folder does not answer, as on an NFS server that stopped, once it is told to stop", func() {
		sut.HangTheNextRingFile()
		Expect(sut.TryReadFor(100 * time.Millisecond)).To(MatchError(context.DeadlineExceeded))
	})
})

var _ = Describe("The folder store", onFakeClock(), func() {
	storetest.ItKeepsTheStorePromises(func() storetest.Subject {
		sut := forFolder()
		sut.StartAtRing(8, "r-0", "r-1", "r-2")
		return storetest.Subject{Store: sut.Process(), SecondProcess: sut.Process()}
	})

	Context("with no ring written yet", func() {
		var sut *folderSUT
		BeforeEach(func() { sut = forFolder() })

		It("reads an empty state, and writes the first ring", func() {
			Expect(sut.Read()).To(Equal(store.State{}))
			sut.StartAtRing(1, "r-0")
			Expect(sut.Read()).To(Equal(store.State{Current: 1, Receivers: []string{"r-0"}, Shards: 64}))
		})

		It("keeps the state as JSON, in the ring's numbered file", func() {
			sut.StartAtRing(1, "r-0")
			Expect(sut.NewestRingFile()).To(MatchJSON(`{"current":1,"receivers":["r-0"],"next":0,"next_receivers":null,"shards":64,"next_shards":0}`))
		})

		It("refuses a step that is neither a proposal nor a commit, and writes nothing", func() {
			Expect(sut.TrySwap(store.State{}, store.State{Current: 5})).To(MatchError(store.ErrNotAStep))
			Expect(sut.Files()).To(BeEmpty())
		})
	})

	Context("with a ring written", func() {
		var sut *folderSUT
		BeforeEach(func() {
			sut = forFolder()
			sut.StartAtRing(3, "r-0")
		})

		It("cleans up behind each write, keeping the newest files and the boundary", func() {
			Expect(sut.Files()).To(ConsistOf("ring.5", "ring.6", "ring.boundary.4", "ring.boundary.3"))
		})

		It("calls it a conflict when another process wrote the next file between its read and its write", func() {
			Eventually(sut.RaceFindsTheNextNameTaken).Should(BeTrue())
		})

		It("refuses a state that is not JSON, rather than guess a ring", func() {
			sut.WriteStateByHand(`current: 8`)
			Expect(sut.TryRead()).To(MatchError(folder.ErrUnreadable))
			Expect(sut.TryProposeFrom(store.State{Current: 3, Receivers: []string{"r-0"}}, "r-1")).To(MatchError(folder.ErrUnreadable))
		})

		It("ignores files it did not write, such as one left half written by a crash", func() {
			sut.WriteFileByHand(".tmp-123", "half")
			sut.WriteFileByHand("notes.txt", "hello")
			Expect(sut.Read().Current).To(Equal(ring.Version(3)))
		})

		It("still writes when a cleanup fails, and leaves the files for the next one", func() {
			sut.BlockTheOldestRingFile()
			sut.ProposeFrom(sut.Read(), "r-1")
			Expect(sut.Read().Next).To(Equal(ring.Version(4)))
		})

		It("writes nothing once it is told to stop", func() {
			Expect(sut.TrySwapUntilCancelled()).To(MatchError(context.Canceled))
			Expect(sut.Read().Next).To(BeZero())
		})

		It("gives the error of a folder that is gone", func() {
			process := sut.Process()
			sut.RemoveTheFolder()
			Expect(sut.ErrorsOfEveryCallIn(process)).To(HaveEach(HaveOccurred()))
		})

		It("gives the error of a file it cannot make, as in a folder whose path leaves no room for a temporary name", func() {
			sut = forFolderWithPathOf(4085)
			Expect(sut.TryProposeFrom(store.State{}, "r-0")).To(HaveOccurred())
		})

		It("gives the error of a ring file it cannot read", func() {
			sut.BlockTheNextRingName()
			Expect(sut.TryRead()).To(HaveOccurred())
		})
	})

	Context("watching", func() {
		var sut *folderSUT
		BeforeEach(func() {
			sut = forFolder()
			sut.StartAtRing(1, "r-0")
		})

		It("sees a change no process of its own made, as it reads the ring again and again", func() {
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
			restore := sut.HideTheFolder()
			sut.NothingArrivesForAFewReads(watch)
			restore()
			sut.WriteStateByHand(`{"current":2,"receivers":["r-1"],"next":0,"next_receivers":null,"shards":64}`)
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(2))))
		})

		It("skips a state it cannot read, and sends the next good one", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.WriteStateByHand(`current: 2`)
			sut.NothingArrivesForAFewReads(watch)
			sut.WriteStateByHand(`{"current":2,"receivers":["r-1"],"next":0,"next_receivers":null,"shards":64}`)
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(2))))
		})

		It("sends nothing while the ring does not change, or is written again unchanged", func() {
			watch := sut.Watch()
			Eventually(watch).Should(Receive(HaveField("Current", ring.Version(1))))
			sut.WriteStateByHand(`{"current":1,"receivers":["r-0"],"next":0,"next_receivers":null,"shards":64}`)
			Consistently(watch, 200*time.Millisecond).ShouldNot(Receive())
		})
	})

	Context("holding the proposer role", func() {
		var sut *folderSUT
		BeforeEach(func() { sut = forFolder() })

		It("keeps the role in a chain of its own, next to the ring", func() {
			sut.BecomeProposer(sut.Process())
			Expect(sut.Files()).To(ContainElement(HavePrefix("proposer.")))
		})

		It("renews the role by writing the next file, and cleans up behind it", func() {
			sut.BecomeProposer(sut.Process())
			Eventually(sut.NewestRoleNumber).Should(BeNumerically(">", 3))
			Eventually(sut.RoleFileCount).Should(BeNumerically("<=", 3))
		})

		It("learns it lost the role when another process wrote the role's next file", func() {
			held := sut.BecomeProposer(sut.Process())
			sut.TakeTheNextRoleName()
			Eventually(held.Done()).Should(BeClosed())
		})

		It("has given the role up by the time it tells the holder the role ended", func() {
			held, resign := sut.BecomeProposerUntilResigned(sut.Process())
			resign()
			Eventually(held.Done()).Should(BeClosed())
			Expect(sut.RoleGivenUp()).To(BeTrue())
		})

		It("passes the role on once a holder that died stops renewing, as timed on the taker's own clock", func() {
			sut.WriteRoleByHand("a holder that died")
			waiting := sut.StartBecomingProposer(sut.Process())
			Consistently(waiting, 150*time.Millisecond).ShouldNot(BeClosed())
			Eventually(waiting).WithTimeout(5 * time.Second).Should(BeClosed())
		})

		It("keeps trying while the folder fails, and takes the role once it is back", func() {
			process := sut.Process()
			restore := sut.HideTheFolder()
			waiting := sut.StartBecomingProposer(process)
			Consistently(waiting, 100*time.Millisecond).ShouldNot(BeClosed())
			restore()
			Eventually(waiting).Should(BeClosed())
		})

		It("never takes the role from a holder that keeps renewing, however long another process waits", func() {
			holder := sut.BecomeProposer(sut.Process())
			waiter := sut.StartBecomingProposer(sut.Process())
			Consistently(waiter, 3*testLease().Duration).ShouldNot(BeClosed())
			Expect(holder.Err()).NotTo(HaveOccurred())
		})

		It("stops trying when it is told to", func() {
			sut.WriteRoleByHand("someone alive")
			Expect(sut.TryBecomeProposerUntilCancelled()).To(MatchError(context.Canceled))
		})

		It("takes no role once it is told to stop, even a free one, so a sender shutting down does not take and give up the role again and again", func() {
			sut.WriteRoleByHand("")
			Expect(sut.TryBecomeProposerUntilCancelled()).To(MatchError(context.Canceled))
			Expect(sut.RoleFileCount()).To(Equal(1))
		})
	})

	Context("being made", func() {
		var sut *folderSUT
		BeforeEach(func() { sut = forFolder() })

		It("refuses times where the holder could not renew the role before it ends, or a watch that never reads", func() {
			Expect(sut.TryMakeWithTimes(folder.LeaseTimes{Duration: time.Second}, time.Second)).To(MatchError(folder.ErrTimes))
			Expect(sut.TryMakeWithTimes(folder.LeaseTimes{Duration: time.Second, RetryPeriod: time.Second}, time.Second)).To(MatchError(folder.ErrTimes))
			Expect(sut.TryMakeWithTimes(folder.LeaseTimes{Duration: time.Second, RetryPeriod: time.Millisecond}, 0)).To(MatchError(folder.ErrTimes))
		})

		It("refuses a path that is not absolute, missing, or not a folder", func() {
			Expect(sut.TryMakeAt("rings/team-a")).To(MatchError(folder.ErrPath))
			Expect(sut.TryMakeAt(sut.Path("missing"))).To(MatchError(folder.ErrPath))
			sut.WriteFileByHand("a-file", "")
			Expect(sut.TryMakeAt(sut.Path("a-file"))).To(MatchError(folder.ErrPath))
		})
	})
})

// testLease is short, so a test of a lost role waits a few renewals of 20
// milliseconds and a lease of 300, not of 2 and 15 seconds; a watch reads
// every 20 milliseconds.
func testLease() folder.LeaseTimes {
	return folder.LeaseTimes{Duration: 300 * time.Millisecond, RetryPeriod: 20 * time.Millisecond}
}

const testReadEvery = 20 * time.Millisecond

type folderSUT struct {
	path   string
	writer *folder.Store
}

func forFolder() *folderSUT {
	return &folderSUT{path: tempFolder()}
}

// forFolderWithPathOf makes a folder whose path is this many bytes long,
// nested in folders of at most 200 bytes each. Linux refuses a path of
// 4096 bytes or more: a ring file's short name still fits after it, a
// temporary file's longer one does not.
func forFolderWithPathOf(length int) *folderSUT {
	path := tempFolder()
	for len(path) < length {
		part := min(200, length-len(path)-1)
		if rest := length - len(path) - 1 - part; rest > 0 && rest < 2 {
			part--
		}
		path = filepath.Join(path, strings.Repeat("d", part))
		Expect(os.Mkdir(path, 0o750)).WithOffset(1).To(Succeed())
	}
	Expect(path).WithOffset(1).To(HaveLen(length))
	return &folderSUT{path: path}
}

// tempFolder makes a folder deleted after the test. A role given up as the
// test ends may still be writing its last file, so the delete tries until
// the folder is gone; once it is, nothing can write in it.
func tempFolder() string {
	path, err := os.MkdirTemp("", "folder-store-")
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	DeferCleanup(func() {
		Eventually(func() error { return os.RemoveAll(path) }).Should(Succeed())
	})
	return path
}

func (s *folderSUT) Path(name string) string { return filepath.Join(s.path, name) }

func (s *folderSUT) Process() *folder.Store {
	process, err := folder.New(s.path, testLease(), testReadEvery)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return process
}

func (s *folderSUT) ProcessReadingHourly() *folder.Store {
	process, err := folder.New(s.path, testLease(), time.Hour)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return process
}

func (s *folderSUT) TryMakeWithTimes(lease folder.LeaseTimes, readEvery time.Duration) error {
	_, err := folder.New(s.path, lease, readEvery)
	return err
}

func (s *folderSUT) TryMakeAt(path string) error {
	_, err := folder.New(path, testLease(), testReadEvery)
	return err
}

// StartAtRing writes rings up to version, each proposed and committed.
func (s *folderSUT) StartAtRing(version ring.Version, receivers ...string) {
	s.writer = s.Process()
	for {
		from, err := s.writer.Read(context.Background())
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
		Expect(s.writer.Swap(context.Background(), from, proposed)).WithOffset(1).To(Succeed())
		fenced := map[string]ring.Version{}
		for _, receiver := range from.Receivers {
			fenced[receiver] = proposed.Next
		}
		committed, err := store.Commit(proposed, fenced, nil)
		Expect(err).WithOffset(1).NotTo(HaveOccurred())
		Expect(s.writer.Swap(context.Background(), proposed, committed)).WithOffset(1).To(Succeed())
	}
}

// TrySwapUntilCancelled proposes from the ring in the folder with a
// context that has already ended.
func (s *folderSUT) TrySwapUntilCancelled() error {
	from := s.Read()
	to, err := store.Propose(from, []string{"r-9"}, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return s.Process().Swap(ctx, from, to)
}

// HangTheNextRingFile puts a named pipe at the next ring name: opening it
// to read waits until someone opens it to write, as a call to a server
// that stopped answering waits. The cleanup opens it, so the call ends.
func (s *folderSUT) HangTheNextRingFile() {
	name := "ring." + strconv.FormatUint(s.newest("ring")+1, 10)
	Expect(syscall.Mkfifo(s.Path(name), 0o600)).WithOffset(1).To(Succeed())
	DeferCleanup(func() {
		root, err := os.OpenRoot(s.path)
		Expect(err).NotTo(HaveOccurred())
		writer, err := root.OpenFile(name, os.O_WRONLY, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(errors.Join(writer.Close(), root.Close())).To(Succeed())
	})
}

// TryReadFor reads the ring, giving up after timeout.
func (s *folderSUT) TryReadFor(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, err := s.Process().Read(ctx)
	return err
}

func (s *folderSUT) TryRead() error {
	_, err := s.Process().Read(context.Background())
	return err
}

func (s *folderSUT) Read() store.State {
	state, err := s.Process().Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return state
}

func (s *folderSUT) TrySwap(from, to store.State) error {
	return s.Process().Swap(context.Background(), from, to)
}

func (s *folderSUT) TryProposeFrom(from store.State, receivers ...string) error {
	proposed, err := store.Propose(from, receivers, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return s.Process().Swap(context.Background(), from, proposed)
}

func (s *folderSUT) ProposeFrom(from store.State, receivers ...string) {
	Expect(s.TryProposeFrom(from, receivers...)).WithOffset(1).To(Succeed())
}

func (s *folderSUT) ProposeIn(process *folder.Store, receivers ...string) {
	from, err := process.Read(context.Background())
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	proposed, err := store.Propose(from, receivers, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	Expect(process.Swap(context.Background(), from, proposed)).WithOffset(1).To(Succeed())
}

func (s *folderSUT) Files() []string {
	entries, err := os.ReadDir(s.path)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// newest is the highest number of the chain's files, 0 if none.
func (s *folderSUT) newest(chainName string) uint64 {
	var newest uint64
	for _, name := range s.Files() {
		var n uint64
		if _, err := fmt.Sscanf(name, chainName+".%d", &n); err == nil && name == chainName+"."+strconv.FormatUint(n, 10) {
			newest = max(newest, n)
		}
	}
	return newest
}

func (s *folderSUT) NewestRingFile() string {
	body, err := os.ReadFile(s.Path("ring." + strconv.FormatUint(s.newest("ring"), 10)))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return string(body)
}

func (s *folderSUT) NewestRoleNumber() uint64 { return s.newest("proposer") }

func (s *folderSUT) RoleFileCount() int {
	count := 0
	for _, name := range s.Files() {
		var n uint64
		if _, err := fmt.Sscanf(name, "proposer.%d", &n); err == nil && name == "proposer."+strconv.FormatUint(n, 10) {
			count++
		}
	}
	return count
}

func (s *folderSUT) RoleGivenUp() bool {
	body, err := os.ReadFile(s.Path("proposer." + strconv.FormatUint(s.NewestRoleNumber(), 10)))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return len(body) == 0
}

func (s *folderSUT) WriteFileByHand(name, body string) {
	Expect(os.WriteFile(s.Path(name), []byte(body), 0o600)).WithOffset(1).To(Succeed())
}

// WriteStateByHand writes the ring's next file, as another process would.
func (s *folderSUT) WriteStateByHand(state string) {
	s.WriteFileByHand("ring."+strconv.FormatUint(s.newest("ring")+1, 10), state)
}

// WriteRoleByHand writes the role's next file, as another holder would.
func (s *folderSUT) WriteRoleByHand(holder string) {
	s.WriteFileByHand("proposer."+strconv.FormatUint(s.newest("proposer")+1, 10), holder)
}

// RaceFindsTheNextNameTaken lets several processes propose from the same
// state at once, and says whether one found the next name taken after its
// read: the chain's conflict, not a stale version. Each race starts again
// from ring 3, written fresh.
func (s *folderSUT) RaceFindsTheNextNameTaken() bool {
	s.path = tempFolder()
	s.StartAtRing(3, "r-0")
	from := s.Read()
	start := make(chan struct{})
	errs := make(chan error, 8)
	for range 8 {
		process := s.Process()
		go func() {
			defer GinkgoRecover()
			<-start
			proposed, err := store.Propose(from, []string{"r-1"}, 64)
			if err == nil {
				err = process.Swap(context.Background(), from, proposed)
			}
			errs <- err
		}()
	}
	close(start)
	found := false
	for range 8 {
		err := <-errs
		found = found || errors.Is(err, store.ErrConflict) && errors.Is(err, chain.ErrConflict)
	}
	return found
}

// TakeTheNextRoleName writes the role's next file, so the holder's next
// renewal finds its name taken.
func (s *folderSUT) TakeTheNextRoleName() { s.WriteRoleByHand("someone else") }

// BlockTheNextRingName puts a folder where the ring's next file would be:
// a read finds the name but cannot read it.
func (s *folderSUT) BlockTheNextRingName() {
	next := s.Path("ring." + strconv.FormatUint(s.newest("ring")+1, 10))
	Expect(os.Mkdir(next, 0o750)).WithOffset(1).To(Succeed())
}

// BlockTheOldestRingFile puts a folder that is not empty in place of the
// oldest ring file, so a cleanup cannot delete it.
func (s *folderSUT) BlockTheOldestRingFile() {
	oldest := s.Path("ring.1")
	Expect(os.MkdirAll(filepath.Join(oldest, "inside"), 0o750)).WithOffset(1).To(Succeed())
}

func (s *folderSUT) RemoveTheFolder() { Expect(os.RemoveAll(s.path)).WithOffset(1).To(Succeed()) }

// HideTheFolder moves the folder away; the function it gives moves it back.
func (s *folderSUT) HideTheFolder() (restore func()) {
	hidden := s.path + ".hidden"
	Expect(os.Rename(s.path, hidden)).WithOffset(1).To(Succeed())
	return func() { Expect(os.Rename(hidden, s.path)).To(Succeed()) }
}

// NothingArrivesForAFewReads checks the watch sends nothing while a few
// of its reads go by.
func (s *folderSUT) NothingArrivesForAFewReads(watch <-chan store.State) {
	Consistently(watch, 5*testReadEvery, testReadEvery).WithOffset(1).ShouldNot(Receive())
}

// ErrorsOfEveryCallIn reads, writes and watches in process, and gives what
// each call gave.
func (s *folderSUT) ErrorsOfEveryCallIn(process *folder.Store) []error {
	ctx := context.Background()
	_, readErr := process.Read(ctx)
	from := store.State{Current: 3, Receivers: []string{"r-0"}}
	proposed, err := store.Propose(from, []string{"r-1"}, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	swapErr := process.Swap(ctx, from, proposed)
	_, watchErr := process.Watch(ctx)
	return []error{readErr, swapErr, watchErr}
}

func (s *folderSUT) Watch() <-chan store.State { return s.WatchIn(s.Process()) }

func (s *folderSUT) WatchIn(process *folder.Store) <-chan store.State {
	ctx, cancel := context.WithCancel(context.Background())
	DeferCleanup(cancel)
	watch, err := process.Watch(ctx)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return watch
}

func (s *folderSUT) BecomeProposer(process *folder.Store) context.Context {
	held, _ := s.BecomeProposerUntilResigned(process)
	return held
}

func (s *folderSUT) BecomeProposerUntilResigned(process *folder.Store) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	DeferCleanup(cancel)
	held, err := process.BecomeProposer(ctx, func(error) {})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return held, cancel
}

// StartBecomingProposer closes once process holds the role.
func (s *folderSUT) StartBecomingProposer(process *folder.Store) <-chan struct{} {
	ctx, cancel := context.WithCancel(context.Background())
	DeferCleanup(cancel)
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		if _, err := process.BecomeProposer(ctx, func(error) {}); err == nil {
			close(done)
		}
	}()
	return done
}

func (s *folderSUT) TryBecomeProposerUntilCancelled() error {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.Process().BecomeProposer(ctx, func(error) {})
	return err
}
