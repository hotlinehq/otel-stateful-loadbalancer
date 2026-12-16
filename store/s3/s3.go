// Package s3 is the S3 store (docs/decisions/store.md, decision 29): the
// state in one JSON object in a bucket, written with conditional writes
// (If-Match on the ETag S3 gives each stored copy, If-None-Match: * for
// the first ring), so a write fails if the state changed since it was
// read; the proposer role in a lease object next to it; and changes found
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
	// ErrUnreadable refuses a state object that does not hold a state:
	// guessing a ring could give a key two owners.
	ErrUnreadable = errors.New("the store's S3 object does not hold a state")
	// ErrNoConditionalWrites refuses a service that wrote over an object
	// when a condition said not to: its every write would be blind, and
	// two proposers could both win.
	ErrNoConditionalWrites = errors.New("the S3 service ignores If-Match or If-None-Match, so the store cannot write safely")
	// ErrAnswer is an answer of the service that the store cannot use.
	ErrAnswer = errors.New("the S3 service refused the call")
	// ErrTooLarge refuses an object far larger than any ring.
	ErrTooLarge = errors.New("the S3 object is larger than any state")
	// ErrTimes refuses times where the holder could not renew the lease
	// before it ends, or a watch that never reads.
	ErrTimes = errors.New("the S3 store needs a retry period above 0 and shorter than the role's duration, and a read period above 0")
	// ErrPath refuses a state path that is not a JSON file in the bucket.
	ErrPath = errors.New("the S3 store's file_path must end in .json, not start or end with /, and be at most 1024 bytes")
	// ErrEndpoint refuses an endpoint that is not an http or https address.
	ErrEndpoint = errors.New("the S3 store's endpoint must be an http or https address with a host and no query")
)

// maxObject is the most the store reads of an object: a state of a
// thousand receivers is under 100 KiB.
const maxObject = 4 << 20

// maxKey is the longest object key S3 takes.
const maxKey = 1024

// Bucket is where the store's objects are.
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

// Times are how the store reads and holds the role: how long the lease
// lasts unchanged before another process takes it, how often the holder
// renews it and others look at it, and how often a watch reads the state.
// A lost role only slows a ring change: conditional writes, not the
// lease, keep two proposers from both writing.
type Times struct {
	RoleDuration time.Duration
	RetryPeriod  time.Duration
	ReadEvery    time.Duration
}

// Store is one process's view of the state in one bucket.
type Store struct {
	client *http.Client
	// base is the bucket's address; each object's key goes after it.
	base   url.URL
	region string
	// statePath, leasePath and checkPath are the keys of the state, the
	// lease, and the object the conditional write check uses.
	statePath, leasePath, checkPath string
	keys                            func(context.Context) (sigv4.Keys, error)
	times                           Times
	// checked is set once the service has shown it honours conditional
	// writes.
	checked atomic.Bool

	// written closes after each write of this process, so its own watches
	// read at once rather than at their next tick.
	lock    sync.Mutex
	written chan struct{}
}

// New gives the store whose state is at path in bucket, calling through
// client and signing with the keys gets.
func New(client *http.Client, bucket Bucket, path string, keys func(context.Context) (sigv4.Keys, error), times Times) (*Store, error) {
	if times.RetryPeriod <= 0 || times.RetryPeriod >= times.RoleDuration || times.ReadEvery <= 0 {
		return nil, fmt.Errorf("%w: retry period %s, duration %s, read every %s", ErrTimes, times.RetryPeriod, times.RoleDuration, times.ReadEvery)
	}
	if err := errors.Join(CheckPath(path), CheckEndpoint(bucket.Endpoint)); err != nil {
		return nil, err
	}
	base := baseAddress(bucket)
	name := strings.TrimSuffix(path, ".json")
	return &Store{
		client: client, base: base, region: bucket.Region,
		statePath: path, leasePath: name + ".proposer.json", checkPath: name + ".check.json",
		keys: keys, times: times, written: make(chan struct{}),
	}, nil
}

// CheckPath says whether path can hold the state: a JSON file's key, so
// the lease and the check object can sit next to it.
func CheckPath(path string) error {
	if !strings.HasSuffix(path, ".json") || strings.HasPrefix(path, "/") || len(path) > maxKey-len(".proposer") {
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

// object is one object as read: its body and the ETag of that copy.
type object struct {
	body []byte
	etag string
}

// get reads the object at key. found is false when there is none;
// changed is false when its ETag is still unless.
func (s *Store) get(ctx context.Context, key, unless string) (read object, found, changed bool, err error) {
	headers := http.Header{}
	if unless != "" {
		headers.Set("If-None-Match", unless)
	}
	answer, err := s.call(ctx, http.MethodGet, key, nil, headers)
	if err != nil {
		return object{}, false, false, err
	}
	defer func() { _ = answer.Body.Close() }()
	switch answer.StatusCode {
	case http.StatusNotFound:
		return object{}, false, true, nil
	case http.StatusNotModified:
		return object{etag: unless}, true, false, nil
	case http.StatusOK:
	default:
		return object{}, false, false, refused(answer)
	}
	body, err := io.ReadAll(io.LimitReader(answer.Body, maxObject+1))
	if err != nil {
		return object{}, false, false, err
	}
	if len(body) > maxObject {
		return object{}, false, false, fmt.Errorf("%w: %s", ErrTooLarge, key)
	}
	return object{body: body, etag: answer.Header.Get("ETag")}, true, true, nil
}

// put writes body at key if condition holds: a header such as If-Match
// with its value. It gives the new copy's ETag; a condition that failed
// is store.ErrConflict.
func (s *Store) put(ctx context.Context, key string, body []byte, condition, value string) (string, error) {
	headers := http.Header{}
	if condition != "" {
		headers.Set(condition, value)
	}
	answer, err := s.call(ctx, http.MethodPut, key, body, headers)
	if err != nil {
		return "", err
	}
	defer func() { _ = answer.Body.Close() }()
	switch answer.StatusCode {
	case http.StatusOK:
		return answer.Header.Get("ETag"), nil
	// 412: the condition failed. 409: the write raced another, or a
	// delete. 404: the object was deleted since it was read.
	case http.StatusPreconditionFailed, http.StatusConflict, http.StatusNotFound:
		return "", fmt.Errorf("%w: %s answered %d", store.ErrConflict, key, answer.StatusCode)
	default:
		return "", refused(answer)
	}
}

// call signs and sends one call for the object at key.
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
	return fmt.Errorf("%w: %s %s answered %d: %s", ErrAnswer, answer.Request.Method, answer.Request.URL.Path, answer.StatusCode, said)
}

// Read returns the state as stored now; no object yet is the empty state,
// before the first ring.
func (s *Store) Read(ctx context.Context) (store.State, error) {
	state, _, err := s.read(ctx)
	return state, err
}

// read returns the state and the ETag of the copy it read, empty when
// there is no object.
func (s *Store) read(ctx context.Context) (store.State, string, error) {
	read, found, _, err := s.get(ctx, s.statePath, "")
	if err != nil || !found {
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
	condition, value := "If-Match", etag
	if etag == "" {
		condition, value = "If-None-Match", "*"
	}
	if _, err = s.put(ctx, s.statePath, body, condition, value); err != nil {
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
// a write whose condition fails, using an object of its own: a service
// that ignores the conditions would write over the state blindly.
func (s *Store) checkConditions(ctx context.Context) error {
	if s.checked.Load() {
		return nil
	}
	body := []byte(`{"checks":"conditional writes"}`)
	if _, err := s.put(ctx, s.checkPath, body, "", ""); err != nil {
		return err
	}
	for _, condition := range [][2]string{{"If-Match", `"not-its-etag"`}, {"If-None-Match", "*"}} {
		_, err := s.put(ctx, s.checkPath, body, condition[0], condition[1])
		if err == nil {
			return fmt.Errorf("%w: it wrote with %s: %s", ErrNoConditionalWrites, condition[0], condition[1])
		}
		if !errors.Is(err, store.ErrConflict) {
			return err
		}
	}
	s.checked.Store(true)
	return nil
}
