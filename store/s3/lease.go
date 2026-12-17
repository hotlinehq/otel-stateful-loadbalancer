package s3

import (
	"context"
	"crypto/rand"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
)

// The lease is the proposer role's file, two lines of text: the token
// of the process that holds the role, empty once it was given up, and the
// time of the write, in nanoseconds. Each write is a new body and so a new
// ETag: others see the holder is alive by the ETag changing, with no
// clock shared between processes (store decision 32).

// BecomeProposer waits until this process holds the role. The context it
// returns ends when the role is lost: another process wrote the lease, or
// a renewal failed. Ending ctx gives the role up at once. report is told
// of a read or write of the lease that fails while it waits.
func (s *Store) BecomeProposer(ctx context.Context, report func(error)) (context.Context, error) {
	return store.BecomeProposer(ctx, leaseFile{objects: s.objects, path: s.leasePath}, []byte(rand.Text()), s.lease, report)
}

// leaseFile is the lease as store.BecomeProposer reads and writes it, its
// ETag as the tag.
type leaseFile struct {
	objects Objects
	path    string
}

// unreadable stands for the holder of a lease whose body cannot be read:
// it counts as held by someone this process cannot name, taken only once
// it stops changing.
const unreadable = "a lease that cannot be read"

func (l leaseFile) Get(ctx context.Context) (holder []byte, tag string, err error) {
	read, err := l.objects.Get(ctx, l.path, "")
	if err != nil || read.ETag == "" {
		return nil, "", err
	}
	name, readable := parseLease(read.Body)
	if !readable {
		return []byte(unreadable), read.ETag, nil
	}
	return []byte(name), read.ETag, nil
}

// Put refuses an answer with no ETag: the next renewal would have no
// condition to rest on.
func (l leaseFile) Put(ctx context.Context, holder []byte, tag string) (string, error) {
	etag, err := l.objects.Put(ctx, l.path, leaseBody(holder, time.Now()), tag)
	if err == nil && etag == "" {
		return "", fmt.Errorf("%w: PUT %s answered with no ETag", ErrAnswer, l.path)
	}
	return etag, err
}

func leaseBody(holder []byte, at time.Time) []byte {
	return []byte(string(holder) + "\n" + strconv.FormatInt(at.UnixNano(), 10) + "\n")
}

// parseLease reads the holder of a lease's body; readable is false for
// anything but two lines, the second a number.
func parseLease(body []byte) (holder string, readable bool) {
	lines := strings.Split(string(body), "\n")
	if len(lines) != 3 || lines[2] != "" {
		return "", false
	}
	_, err := strconv.ParseUint(lines[1], 10, 64)
	return lines[0], err == nil
}
