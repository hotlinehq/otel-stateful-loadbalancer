package chain_test

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"slices"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder/chain"
)

var _ = Describe("A chain of numbered files", func() {
	var sut *chainSUT

	Context("in a new folder", func() {
		BeforeEach(func() { sut = forEmptyFolder() })

		It("reads as no file yet", func() {
			Expect(sut.Read()).To(Equal(entry{}))
		})

		It("makes file 1 for the first write, and reads it back", func() {
			Expect(sut.Append(0, "first")).To(Equal(uint64(1)))
			Expect(sut.Read()).To(Equal(entry{1, "first"}))
			Expect(sut.Names()).To(ConsistOf("ring.1"))
		})

		It("leaves out names that are not its own, or not a plain number", func() {
			sut.Holds("lease.4", "ring.04", "ring.+5", "ring.x", "ring.boundary.x", "ring.7.tmp", ".ring.9", "ring.")
			Expect(sut.Read()).To(Equal(entry{}))
		})
	})

	Context("with files 1 to 3", func() {
		BeforeEach(func() { sut = forFiles(3) })

		It("reads the newest", func() {
			Expect(sut.Read()).To(Equal(entry{3, "body 3"}))
		})

		It("refuses a write after an older number, whose name is taken", func() {
			Expect(sut.TryAppend(2, "late")).To(MatchError(chain.ErrConflict))
			Expect(sut.Body(3)).To(Equal("body 3"))
		})

		It("walks on to a file made after its listing", func() {
			sut.AfterListing(func() { sut.Holds("ring.4") })
			Expect(sut.Read().Number).To(Equal(uint64(4)))
		})

		It("starts again when the newest listed file is gone before it reads it", func() {
			sut.AfterListing(func() { sut.Remove("ring.3"); sut.Holds("ring.5") })
			Expect(sut.Read().Number).To(Equal(uint64(5)))
		})
	})

	Context("with a boundary", func() {
		BeforeEach(func() { sut = forFiles(4).withBoundary(2) })

		It("calls a write at or below the boundary a conflict, even when its name was free", func() {
			sut.Remove("ring.2")
			Expect(sut.TryAppend(1, "paused writer")).To(MatchError(chain.ErrConflict))
			Expect(sut.Names()).To(ContainElement("ring.2"))
		})

		It("never answers a file at or below the boundary", func() {
			sut.Remove("ring.3", "ring.4")
			Expect(sut.TryReadFor(10)).To(MatchError(context.Canceled))
		})

		It("answers a file above the boundary", func() {
			Expect(sut.Read()).To(Equal(entry{4, "body 4"}))
		})
	})

	Context("when it cleans up", func() {
		BeforeEach(func() { sut = forFiles(6) })

		It("raises the boundary to the newest less Keep (2), then deletes the files up to it", func() {
			sut.Clean()
			Expect(sut.Names()).To(ConsistOf("ring.5", "ring.6", "ring.boundary.4"))
			Expect(sut.Read().Number).To(Equal(uint64(6)))
		})

		It("keeps the highest two boundary files and deletes the older ones", func() {
			sut.Holds("ring.boundary.1", "ring.boundary.2", "ring.boundary.3")
			sut.Clean()
			Expect(sut.BoundaryNames()).To(ConsistOf("ring.boundary.3", "ring.boundary.4"))
		})

		It("leaves a boundary that is already high enough, and deletes up to it", func() {
			sut.Holds("ring.boundary.5")
			sut.Clean()
			Expect(sut.Names()).To(ConsistOf("ring.6", "ring.boundary.5"))
		})

		It("uses a boundary file another cleaner made first", func() {
			sut.AfterListing(func() { sut.Holds("ring.boundary.4") })
			sut.Clean()
			Expect(sut.Names()).To(ConsistOf("ring.5", "ring.6", "ring.boundary.4"))
		})

		It("keeps the newest file with a Keep of 0", func() {
			sut = forFiles(6).withKeep(0)
			sut.Clean()
			Expect(sut.Names()).To(ConsistOf("ring.6", "ring.boundary.5"))
		})

		It("does nothing in a chain shorter than Keep", func() {
			sut = forFiles(1)
			sut.Clean()
			Expect(sut.Names()).To(ConsistOf("ring.1"))
		})
	})

	Context("when the folder fails", func() {
		BeforeEach(func() { sut = forFiles(6) })

		It("passes on a failed listing", func() {
			sut.FailOn("list")
			Expect(sut.TryRead()).To(MatchError(errFolder))
			Expect(sut.TryAppend(6, "x")).To(MatchError(errFolder))
			Expect(sut.TryClean()).To(MatchError(errFolder))
		})

		It("passes on a failed listing of the boundary", func() {
			sut.AfterListing(func() { sut.FailOn("list") })
			Expect(sut.TryRead()).To(MatchError(errFolder))
		})

		It("passes on a failed read", func() {
			sut.FailOn("read")
			Expect(sut.TryRead()).To(MatchError(errFolder))
		})

		It("passes on a failed create, and deletes nothing", func() {
			sut.FailOn("create")
			Expect(sut.TryAppend(6, "x")).To(MatchError(errFolder))
			Expect(sut.TryClean()).To(MatchError(errFolder))
			Expect(sut.Names()).To(HaveLen(6))
		})

		It("passes on a failed delete", func() {
			sut.FailOn("remove")
			Expect(sut.TryClean()).To(MatchError(errFolder))
		})

		It("passes on a failed delete of an old boundary file", func() {
			sut.Holds("ring.boundary.1", "ring.boundary.2")
			sut.FailOn("remove ring.boundary.1")
			Expect(sut.TryClean()).To(MatchError(errFolder))
		})
	})
})

// entry is what a read answers: the file's number and its body.
type entry struct {
	Number uint64
	Body   string
}

var errFolder = errors.New("the folder failed")

type chainSUT struct {
	folder *memoryFolder
	chain  *chain.Chain
}

func forEmptyFolder() *chainSUT {
	folder := &memoryFolder{files: map[string][]byte{}}
	return &chainSUT{folder: folder, chain: chain.New(folder, "ring", 2)}
}

// forFiles holds ring.1 to ring.n, each with the body "body n".
func forFiles(n int) *chainSUT {
	s := forEmptyFolder()
	for i := 1; i <= n; i++ {
		s.folder.files["ring."+strconv.Itoa(i)] = []byte("body " + strconv.Itoa(i))
	}
	return s
}

func (s *chainSUT) withKeep(keep uint64) *chainSUT {
	s.chain = chain.New(s.folder, "ring", keep)
	return s
}

func (s *chainSUT) withBoundary(b int) *chainSUT {
	s.Holds("ring.boundary." + strconv.Itoa(b))
	return s
}

// Holds puts empty files of these names in the folder.
func (s *chainSUT) Holds(names ...string) {
	for _, name := range names {
		s.folder.files[name] = nil
	}
}

func (s *chainSUT) Remove(names ...string) {
	for _, name := range names {
		delete(s.folder.files, name)
	}
}

// AfterListing runs do once, right after the chain's next listing.
func (s *chainSUT) AfterListing(do func()) { s.folder.afterList = do }

// FailOn makes every call of this kind fail ("list", "read", "create",
// "remove"), or only the call of this kind on one name ("remove
// ring.boundary.1").
func (s *chainSUT) FailOn(call string) { s.folder.fail = call }

func (s *chainSUT) read() (entry, error) {
	n, body, err := s.chain.Read(context.Background())
	return entry{n, string(body)}, err
}

func (s *chainSUT) TryRead() error {
	_, err := s.read()
	return err
}

func (s *chainSUT) Read() entry {
	e, err := s.read()
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return e
}

// TryReadFor gives up after this many calls to the folder.
func (s *chainSUT) TryReadFor(calls int) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.folder.callsLeft, s.folder.cancel = calls, cancel
	_, _, err := s.chain.Read(ctx)
	return err
}

func (s *chainSUT) TryAppend(after uint64, body string) error {
	_, err := s.chain.Append(context.Background(), after, []byte(body))
	return err
}

func (s *chainSUT) Append(after uint64, body string) uint64 {
	n, err := s.chain.Append(context.Background(), after, []byte(body))
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return n
}

func (s *chainSUT) TryClean() error { return s.chain.Clean(context.Background()) }

func (s *chainSUT) Clean() { Expect(s.TryClean()).WithOffset(1).To(Succeed()) }

func (s *chainSUT) Names() []string { return slices.Sorted(maps.Keys(s.folder.files)) }

func (s *chainSUT) BoundaryNames() []string {
	var names []string
	for _, name := range s.Names() {
		if len(name) > len("ring.boundary.") && name[:len("ring.boundary.")] == "ring.boundary." {
			names = append(names, name)
		}
	}
	return names
}

func (s *chainSUT) Body(n int) string { return string(s.folder.files["ring."+strconv.Itoa(n)]) }

// memoryFolder is a folder in memory, with hooks to change it between the
// chain's calls and to make a call fail.
type memoryFolder struct {
	files     map[string][]byte
	afterList func()
	fail      string
	callsLeft int
	cancel    context.CancelFunc
}

func (f *memoryFolder) call(kind, name string) error {
	if f.cancel != nil {
		f.callsLeft--
		if f.callsLeft <= 0 {
			f.cancel()
		}
	}
	if f.fail == kind || f.fail == kind+" "+name {
		return errFolder
	}
	return nil
}

func (f *memoryFolder) List(context.Context) ([]string, error) {
	if err := f.call("list", ""); err != nil {
		return nil, err
	}
	names := slices.Collect(maps.Keys(f.files))
	if do := f.afterList; do != nil {
		f.afterList = nil
		do()
	}
	return names, nil
}

func (f *memoryFolder) Read(_ context.Context, name string) ([]byte, error) {
	if err := f.call("read", name); err != nil {
		return nil, err
	}
	body, ok := f.files[name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return body, nil
}

func (f *memoryFolder) Create(_ context.Context, name string, body []byte) (bool, error) {
	if err := f.call("create", name); err != nil {
		return false, err
	}
	if _, taken := f.files[name]; taken {
		return false, nil
	}
	f.files[name] = body
	return true, nil
}

func (f *memoryFolder) Remove(_ context.Context, name string) error {
	if err := f.call("remove", name); err != nil {
		return err
	}
	delete(f.files, name)
	return nil
}
