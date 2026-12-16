// Package chain keeps one record in a folder as a chain of numbered files,
// with no locks and no clocks: the boundary chain of
// docs/tla/filestore/BoundaryChain.tla. Each write makes the next number,
// only if its name is free; cleanup raises a boundary and deletes the files
// at or under it; nobody trusts a file at or under the boundary, so a
// paused writer that remakes a deleted name never counts.
//
// Every call to the folder is one step of the model, in the model's order,
// so a trace of the calls can be checked against it (docs/tla/filestore).
// It uses only Go's standard library and knows nothing of what the files
// hold.
package chain

import (
	"context"
	"errors"
	"io/fs"
	"slices"
	"strconv"
	"strings"
)

// ErrConflict refuses a write: the next number was taken, or is at or
// under the boundary. Nobody will ever trust the file, so it is as if it
// was never written. The caller reads again and decides again.
var ErrConflict = errors.New("the chain changed since it was read")

// ErrNothingAboveBoundary refuses a read of a chain with a boundary and no
// file above it. Cleanup always keeps the newest files above the boundary,
// so files were removed by hand: no read could ever be trusted, and reading
// again would only spin.
var ErrNothingAboveBoundary = errors.New("the chain has no file above its boundary: its files were removed by hand")

// Folder is what a chain needs from the folder its files live in. Each
// method is one call to the file system, done in one step by it. Every
// call fails once ctx has ended, so a read that starts again ends too.
type Folder interface {
	// List returns the names of the files in the folder.
	List(ctx context.Context) ([]string, error)
	// Read returns a file's body, or an error matching fs.ErrNotExist when
	// there is no such file.
	Read(ctx context.Context, name string) ([]byte, error)
	// Create makes a file only if no file has the name, and says whether
	// it did. The file and its name must be on disk before it returns.
	Create(ctx context.Context, name string, body []byte) (bool, error)
	// Remove deletes a file. A file already gone is no error.
	Remove(ctx context.Context, name string) error
}

// Chain is one record's files: name.1, name.2, ... and the boundary files
// name.boundary.B, each empty and named by its value.
type Chain struct {
	folder Folder
	name   string
	keep   uint64
}

// New makes a chain of the files called name in folder. Cleanup keeps the
// boundary keep below the newest file, so the newest keep files stay and a
// read in flight seldom starts again. A keep of 0 counts as 1, since 0
// would delete the newest file.
func New(folder Folder, name string, keep uint64) *Chain {
	return &Chain{folder: folder, name: name, keep: max(keep, 1)}
}

// listing is what one listing of the folder shows of this chain.
type listing struct {
	newest uint64   // the highest file number, 0 if none
	files  []uint64 // the file numbers, lowest first
	bounds []uint64 // the boundary values, lowest first
}

func (l listing) boundary() uint64 { return highest(l.bounds) }

// highest is the last of a list sorted lowest first, or 0.
func highest(sorted []uint64) uint64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[len(sorted)-1]
}

func (c *Chain) list(ctx context.Context) (listing, error) {
	names, err := c.folder.List(ctx)
	if err != nil {
		return listing{}, err
	}
	var l listing
	for _, name := range names {
		if v, ok := c.number(name, ".boundary."); ok {
			l.bounds = append(l.bounds, v)
		} else if n, ok := c.number(name, "."); ok {
			l.files = append(l.files, n)
		}
	}
	slices.Sort(l.files)
	slices.Sort(l.bounds)
	l.newest = highest(l.files)
	return l, nil
}

// number reads name as the chain's name, then sep, then a number written
// plainly: no sign, no leading zeros, not 0. Anything else is not the
// chain's, such as another chain's file or a temporary one.
func (c *Chain) number(name, sep string) (uint64, bool) {
	text, ok := strings.CutPrefix(name, c.name+sep)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != text {
		return 0, false
	}
	return n, true
}

func (c *Chain) fileName(n uint64) string { return c.name + "." + strconv.FormatUint(n, 10) }

func (c *Chain) boundaryName(v uint64) string {
	return c.name + ".boundary." + strconv.FormatUint(v, 10)
}

// Read returns the newest file it can trust, its number and body; number 0
// and no body when the chain has no file yet. It lists the folder, reads on
// from the highest file listed while the next name exists, then lists again
// for the boundary, and trusts the file only if it is above it. Otherwise
// it starts again, until a call fails as ctx ends.
func (c *Chain) Read(ctx context.Context) (uint64, []byte, error) {
	for {
		l, err := c.list(ctx)
		if err != nil {
			return 0, nil, err
		}
		at := l.newest - min(l.newest, 1)
		var body []byte
		seen := false // whether the walk read a file
		for {
			next, err := c.folder.Read(ctx, c.fileName(at+1))
			if errors.Is(err, fs.ErrNotExist) {
				break
			}
			if err != nil {
				return 0, nil, err
			}
			at, body, seen = at+1, next, true
		}
		l, err = c.list(ctx)
		if err != nil {
			return 0, nil, err
		}
		if at == 0 && l.boundary() == 0 || seen && at > l.boundary() {
			return at, body, nil
		}
		if l.boundary() > 0 && l.newest <= l.boundary() {
			return 0, nil, ErrNothingAboveBoundary
		}
	}
}

// Append writes body as the file after the one read, number after, and
// returns its number. It fails with ErrConflict when that name is taken,
// or when, listed after the write, the boundary is at or above it.
func (c *Chain) Append(ctx context.Context, after uint64, body []byte) (uint64, error) {
	n := after + 1
	made, err := c.folder.Create(ctx, c.fileName(n), body)
	if err != nil {
		return 0, err
	}
	if !made {
		return 0, ErrConflict
	}
	l, err := c.list(ctx)
	if err != nil {
		return 0, err
	}
	if n <= l.boundary() {
		return 0, ErrConflict
	}
	return n, nil
}

// Clean raises the boundary to the newest file less keep, then deletes the
// files it listed at or under the boundary, then the boundary files it
// listed below the highest two. A boundary file another cleaner made first
// holds the same value, so it counts as made.
func (c *Chain) Clean(ctx context.Context) error {
	l, err := c.list(ctx)
	if err != nil {
		return err
	}
	known, bounds := l.boundary(), l.bounds
	if want := l.newest - min(l.newest, c.keep); want > known {
		if _, err := c.folder.Create(ctx, c.boundaryName(want), nil); err != nil {
			return err
		}
		known, bounds = want, append(bounds, want)
	}
	for _, n := range l.files {
		if n > known {
			break
		}
		if err := c.folder.Remove(ctx, c.fileName(n)); err != nil {
			return err
		}
	}
	for _, v := range bounds[:max(len(bounds), 2)-2] {
		if err := c.folder.Remove(ctx, c.boundaryName(v)); err != nil {
			return err
		}
	}
	return nil
}
