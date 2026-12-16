// Package s3 is the S3 store (docs/decisions/store.md, decision 29): the
// state in one JSON file in a bucket, written with conditional writes
// (If-Match on the ETag S3 gives each stored copy, If-None-Match: * for
// the first ring), so a write fails if the state changed since it was
// read; the proposer role in a lease file next to it; and changes found
// by reading the state every second. It works with any service that
// speaks S3's API and honours those conditions, which it checks before
// its first write. It speaks plain HTTP with Go's standard library and
// signs each call itself (package sigv4): no AWS SDK.
package s3

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/sigv4"
)

var (
	// ErrUnreadable refuses a state file that does not hold a state:
	// guessing a ring could give a key two owners.
	ErrUnreadable = errors.New("the S3 store's file does not hold a state")
	// ErrNoConditionalWrites refuses a service that wrote over a file
	// when a condition said not to: its every write would be blind, and
	// two proposers could both win.
	ErrNoConditionalWrites = errors.New("the S3 service ignores If-Match or If-None-Match, so the store cannot write safely")
	// ErrAnswer is an answer of the service that the store cannot use.
	ErrAnswer = errors.New("the S3 service refused the call")
	// ErrTooLarge refuses a file far larger than any ring.
	ErrTooLarge = errors.New("the S3 store's file is larger than any state")
	// ErrTimes refuses times where the holder could not renew the lease
	// before it ends, or a watch that never reads.
	ErrTimes = errors.New("the S3 store needs a retry period above 0 and shorter than the lease's duration, and a read period above 0")
	// ErrPath refuses a state path that is not a JSON file in the bucket,
	// or that is the lease or check file of another ring.
	ErrPath = errors.New("the S3 store's file_path must end in .json but not in .proposer.json or .check.json, not start with /, " +
		"and be at most 1015 bytes")
	// ErrEndpoint refuses an endpoint that is not an http or https address.
	ErrEndpoint = errors.New("the S3 store's endpoint must be an http or https address with a host and no query")
)

// maxFile is the most the store reads of a file: a state of a thousand
// receivers is under 100 KiB.
const maxFile = 4 << 20

// maxKey is the longest key (a file's path in the bucket) S3 takes.
const maxKey = 1024

// Bucket is where the store's files are.
type Bucket struct {
	// Endpoint is the service's address, such as http://minio:9000; empty
	// is AWS in Region.
	Endpoint string
	// Region names the region the signature is for; services other than
	// AWS have their own rule, such as auto for Cloudflare R2.
	Region string
	// Name is the bucket's name.
	Name string
	// PathStyle puts the bucket in the path, not the host name, as MinIO
	// and some other services need.
	PathStyle bool
}

// LeaseTimes are how the proposer role is held: how long the lease lasts
// unchanged before another process takes it, and how often the holder
// renews it and others look at it. A lost role only slows a ring change:
// conditional writes, not the lease, keep two proposers from both writing.
type LeaseTimes struct {
	Duration    time.Duration
	RetryPeriod time.Duration
}

// Store is one process's view of the state in one bucket.
type Store struct {
	client *http.Client
	// base is the bucket's address; each object's key goes after it.
	base   url.URL
	region string
	// statePath, leasePath and checkPath are the paths of the state, the
	// lease, and the file the conditional write check uses.
	statePath, leasePath, checkPath string
	keys                            func(context.Context) (sigv4.Keys, error)
	lease                           LeaseTimes
	// readEvery is how often a watch reads the state.
	readEvery time.Duration
	// checked is set once the service has shown it honours conditional
	// writes.
	checked atomic.Bool

	// written closes after each write of this process, so its own watches
	// read at once rather than at their next tick.
	lock    sync.Mutex
	written chan struct{}
}

// New gives the store whose state is at path in bucket, calling through
// client, signing with the keys gets, and reading the state every
// readEvery while watched.
func New(client *http.Client, bucket Bucket, path string, keys func(context.Context) (sigv4.Keys, error), lease LeaseTimes, readEvery time.Duration) (*Store, error) {
	if lease.RetryPeriod <= 0 || lease.RetryPeriod >= lease.Duration || readEvery <= 0 {
		return nil, fmt.Errorf("%w: retry period %s, duration %s, read every %s", ErrTimes, lease.RetryPeriod, lease.Duration, readEvery)
	}
	if err := errors.Join(CheckPath(path), CheckEndpoint(bucket.Endpoint)); err != nil {
		return nil, err
	}
	base := baseAddress(bucket)
	name := strings.TrimSuffix(path, ".json")
	return &Store{
		client: client, base: base, region: bucket.Region,
		statePath: path, leasePath: name + ".proposer.json", checkPath: name + ".check.json",
		keys: keys, lease: lease, readEvery: readEvery, written: make(chan struct{}),
	}, nil
}

// CheckPath says whether path can hold the state: a JSON file's path, so
// the lease and the check file can sit next to it, and not another ring's
// lease or check file, which that ring would write over.
func CheckPath(path string) error {
	if !strings.HasSuffix(path, ".json") || strings.HasSuffix(path, ".proposer.json") || strings.HasSuffix(path, ".check.json") ||
		strings.HasPrefix(path, "/") || len(path) > maxKey-len(".proposer") {
		return fmt.Errorf("%w: %q", ErrPath, path)
	}
	return nil
}

// CheckEndpoint says whether endpoint is a service's address; empty is
// AWS.
func CheckEndpoint(endpoint string) error {
	if endpoint == "" {
		return nil
	}
	address, err := url.Parse(endpoint)
	if err != nil || (address.Scheme != "http" && address.Scheme != "https") || address.Host == "" || address.RawQuery != "" {
		return fmt.Errorf("%w: %q", ErrEndpoint, endpoint)
	}
	return nil
}

// baseAddress is the address each key goes after: the bucket in the host
// name, or in the path, after the endpoint's own path.
func baseAddress(bucket Bucket) url.URL {
	endpoint := "https://s3." + bucket.Region + ".amazonaws.com"
	if bucket.Endpoint != "" {
		endpoint = bucket.Endpoint
	}
	// CheckEndpoint has parsed it already.
	base, _ := url.Parse(endpoint)
	base.Path = strings.TrimSuffix(base.Path, "/")
	if bucket.PathStyle {
		base.Path += "/" + bucket.Name
	} else {
		base.Host = bucket.Name + "." + base.Host
	}
	return *base
}

// file is one file as read: its body and the ETag of that copy. The ETag
// is empty when there is no file.
type file struct {
	body []byte
	etag string
}

// get reads the file at key. When its ETag is still unless, the service
// sends no body, and get gives the file with that ETag alone.
func (s *Store) get(ctx context.Context, key, unless string) (file, error) {
	headers := http.Header{}
	if unless != "" {
		headers.Set("If-None-Match", unless)
	}
	answer, err := s.call(ctx, http.MethodGet, key, nil, headers)
	if err != nil {
		return file{}, err
	}
	defer func() { _ = answer.Body.Close() }()
	switch answer.StatusCode {
	case http.StatusNotFound:
		return file{}, missingBucket(answer)
	case http.StatusNotModified:
		return file{etag: unless}, nil
	case http.StatusOK:
	default:
		return file{}, refused(answer)
	}
	body, err := io.ReadAll(io.LimitReader(answer.Body, maxFile+1))
	if err != nil {
		return file{}, err
	}
	if len(body) > maxFile {
		return file{}, fmt.Errorf("%w: %s", ErrTooLarge, key)
	}
	// With no ETag, the next write would have no condition to rest on.
	etag := answer.Header.Get("ETag")
	if etag == "" {
		return file{}, fmt.Errorf("%w: GET %s answered with no ETag", ErrAnswer, answer.Request.URL.Path)
	}
	return file{body: body, etag: etag}, nil
}

// onlyIf is the condition of a write: If-Match on the ETag of the copy
// read, or If-None-Match: * when there was no file.
func onlyIf(etag string) http.Header {
	if etag == "" {
		return http.Header{"If-None-Match": {"*"}}
	}
	return http.Header{"If-Match": {etag}}
}

// put writes body at key if the condition holds. It gives the new copy's
// ETag; a condition that failed is store.ErrConflict.
func (s *Store) put(ctx context.Context, key string, body []byte, condition http.Header) (string, error) {
	answer, err := s.call(ctx, http.MethodPut, key, body, condition)
	if err != nil {
		return "", err
	}
	defer func() { _ = answer.Body.Close() }()
	switch answer.StatusCode {
	case http.StatusOK:
		return answer.Header.Get("ETag"), nil
	// 412: the condition failed. 409: the write raced another, or a
	// delete. 404: the file was deleted since it was read, unless the
	// bucket is missing.
	case http.StatusNotFound:
		if err := missingBucket(answer); err != nil {
			return "", err
		}
		return "", fmt.Errorf("%w: %s answered %d", store.ErrConflict, key, answer.StatusCode)
	case http.StatusPreconditionFailed, http.StatusConflict:
		return "", fmt.Errorf("%w: %s answered %d", store.ErrConflict, key, answer.StatusCode)
	default:
		return "", refused(answer)
	}
}

// call signs and sends one call for the file at key.
func (s *Store) call(ctx context.Context, method, key string, body []byte, headers http.Header) (*http.Response, error) {
	keys, err := s.keys(ctx)
	if err != nil {
		return nil, err
	}
	address := s.base
	address.Path += "/" + key
	// It cannot fail: the method is the store's own, and the address was
	// parsed in New.
	request, _ := http.NewRequestWithContext(ctx, method, address.String(), bytes.NewReader(body))
	request.URL = &address
	for name, values := range headers {
		request.Header[name] = values
	}
	sigv4.Sign(request, body, keys, s.region, "s3", time.Now())
	return s.client.Do(request)
}

// refused is an answer the store cannot use, with its status and the
// start of what the service said, such as its error code.
func refused(answer *http.Response) error {
	said, _ := io.ReadAll(io.LimitReader(answer.Body, 512))
	return refusal(answer, said)
}

// missingBucket is the error of a 404 answer whose code says the bucket,
// not the file, is missing, as with a mistyped bucket name; nil when it is
// only the file.
func missingBucket(answer *http.Response) error {
	said, _ := io.ReadAll(io.LimitReader(answer.Body, 512))
	if bytes.Contains(said, []byte("<Code>NoSuchBucket</Code>")) {
		return refusal(answer, said)
	}
	return nil
}

func refusal(answer *http.Response, said []byte) error {
	return fmt.Errorf("%w: %s %s answered %d: %s", ErrAnswer, answer.Request.Method, answer.Request.URL.Path, answer.StatusCode, said)
}

// Read returns the state as stored now; no file yet is the empty state,
// before the first ring.
func (s *Store) Read(ctx context.Context) (store.State, error) {
	state, _, err := s.read(ctx)
	return state, err
}

// read returns the state and the ETag of the copy it read, empty when
// there is no file.
func (s *Store) read(ctx context.Context) (store.State, string, error) {
	read, err := s.get(ctx, s.statePath, "")
	if err != nil || read.etag == "" {
		return store.State{}, "", err
	}
	state, err := parse(read.body)
	return state, read.etag, err
}

func parse(body []byte) (store.State, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return store.State{}, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	// An empty object would read as no ring.
	for _, name := range []string{"current", "receivers", "next", "next_receivers"} {
		if _, ok := fields[name]; !ok {
			return store.State{}, fmt.Errorf("%w: the field %s is missing", ErrUnreadable, name)
		}
	}
	var state store.State
	if err := json.Unmarshal(body, &state); err != nil {
		return store.State{}, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return state, nil
}

// Swap writes to only if the stored Current and Next are still from's:
// it reads the state fresh, checks its versions, and writes with If-Match
// on the ETag of the copy it read, so a write in between fails. Versions
// only go up, so no two writes hold the same body, and an ETag never
// comes back for another state.
func (s *Store) Swap(ctx context.Context, from, to store.State) error {
	body, err := json.Marshal(to)
	if err := errors.Join(store.CheckStep(from, to), err); err != nil {
		return err
	}
	if err := s.checkConditions(ctx); err != nil {
		return err
	}
	stored, etag, err := s.read(ctx)
	if err != nil {
		return err
	}
	if stored.Current != from.Current || stored.Next != from.Next {
		return fmt.Errorf("%w: stored %d/%d, read %d/%d", store.ErrConflict, stored.Current, stored.Next, from.Current, from.Next)
	}
	if _, err = s.put(ctx, s.statePath, body, onlyIf(etag)); err != nil {
		return err
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	close(s.written)
	s.written = make(chan struct{})
	return nil
}

// nextWrite closes after the next write of this process.
func (s *Store) nextWrite() <-chan struct{} {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.written
}

// checkConditions makes sure, once per process, that the service refuses
// a write whose condition fails, using a file of its own: a service that
// ignores the conditions would write over the state blindly. Every write
// it makes has a condition, so a bucket policy that refuses writes with
// none lets it through. The first makes the file if there is none yet.
func (s *Store) checkConditions(ctx context.Context) error {
	if s.checked.Load() {
		return nil
	}
	body := []byte(`{"checks":"conditional writes"}`)
	if _, err := s.put(ctx, s.checkPath, body, onlyIf("")); err != nil && !errors.Is(err, store.ErrConflict) {
		return err
	}
	for _, condition := range []http.Header{onlyIf(`"not-its-etag"`), onlyIf("")} {
		_, err := s.put(ctx, s.checkPath, body, condition)
		if err == nil {
			return fmt.Errorf("%w: it wrote with %v", ErrNoConditionalWrites, condition)
		}
		if !errors.Is(err, store.ErrConflict) {
			return err
		}
	}
	s.checked.Store(true)
	return nil
}
