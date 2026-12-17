package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/sigv4"
)

var (
	// ErrAnswer is an answer of the service that the store cannot use.
	ErrAnswer = errors.New("the S3 service refused the call")
	// ErrTooLarge refuses a file far larger than any ring.
	ErrTooLarge = errors.New("the S3 store's file is larger than any state")
	// ErrEndpoint refuses an endpoint that is not an http or https address.
	ErrEndpoint = errors.New("the S3 store's endpoint must be an http or https address with a host and no query")
)

// maxFile is the most the store reads of a file: a state of a thousand
// receivers is under 100 KiB.
const maxFile = 4 << 20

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

// Service is a bucket of a real service that speaks S3's API: the store's
// Objects, over HTTP, each call signed.
type Service struct {
	client *http.Client
	// base is the bucket's address; each object's key goes after it.
	base   url.URL
	region string
	keys   func(context.Context) (sigv4.Keys, error)
}

// NewService gives bucket, calling through client and signing with the
// keys gets.
func NewService(client *http.Client, bucket Bucket, keys func(context.Context) (sigv4.Keys, error)) (*Service, error) {
	if err := CheckEndpoint(bucket.Endpoint); err != nil {
		return nil, err
	}
	return &Service{client: client, base: baseAddress(bucket), region: bucket.Region, keys: keys}, nil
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

// Get reads the object at key, with If-None-Match on unless: when the
// object's ETag is still unless, the service sends no body, and Get gives
// that ETag alone.
func (s *Service) Get(ctx context.Context, key, unless string) (Object, error) {
	headers := http.Header{}
	if unless != "" {
		headers.Set("If-None-Match", unless)
	}
	answer, err := s.call(ctx, http.MethodGet, key, nil, headers)
	if err != nil {
		return Object{}, err
	}
	defer func() { _ = answer.Body.Close() }()
	switch answer.StatusCode {
	case http.StatusNotFound:
		return Object{}, missingBucket(answer)
	case http.StatusNotModified:
		return Object{ETag: unless}, nil
	case http.StatusOK:
	default:
		return Object{}, refused(answer)
	}
	body, err := io.ReadAll(io.LimitReader(answer.Body, maxFile+1))
	if err != nil {
		return Object{}, err
	}
	if len(body) > maxFile {
		return Object{}, fmt.Errorf("%w: %s", ErrTooLarge, key)
	}
	// With no ETag, the next write would have no condition to rest on.
	etag := answer.Header.Get("ETag")
	if etag == "" {
		return Object{}, fmt.Errorf("%w: GET %s answered with no ETag", ErrAnswer, answer.Request.URL.Path)
	}
	return Object{Body: body, ETag: etag}, nil
}

// Put writes body at key with If-Match on etag, or If-None-Match: * when
// etag is empty.
func (s *Service) Put(ctx context.Context, key string, body []byte, etag string) (string, error) {
	condition := http.Header{"If-Match": {etag}}
	if etag == "" {
		condition = http.Header{"If-None-Match": {"*"}}
	}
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
func (s *Service) call(ctx context.Context, method, key string, body []byte, headers http.Header) (*http.Response, error) {
	keys, err := s.keys(ctx)
	if err != nil {
		return nil, err
	}
	address := s.base
	address.Path += "/" + key
	// It cannot fail: the method is the store's own, and the address was
	// parsed in NewService.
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
