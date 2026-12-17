package s3test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3"
)

// Objects is a fake bucket in memory: the S3 store's two calls, s3.Objects,
// with no network in between. Like S3, it gives each stored copy an ETag
// that changes with its content. Server serves one over HTTP, for a store
// in another process.
type Objects struct {
	lock    sync.Mutex
	objects map[string]s3.Object
	// ignoreConditions writes as a service that does not know the
	// conditions does: blindly.
	ignoreConditions bool
}

// NewObjects gives an empty bucket.
func NewObjects() *Objects { return &Objects{objects: map[string]s3.Object{}} }

// Get reads the object at key; when its ETag is still unless, it gives
// that ETag alone, with no body.
func (b *Objects) Get(_ context.Context, key, unless string) (s3.Object, error) {
	b.lock.Lock()
	defer b.lock.Unlock()
	object, ok := b.objects[key]
	switch {
	case !ok:
		return s3.Object{}, nil
	case object.ETag == unless:
		return s3.Object{ETag: unless}, nil
	}
	return object, nil
}

// Put writes body at key only if the object's ETag is still etag, or,
// with etag empty, only if there is none.
func (b *Objects) Put(_ context.Context, key string, body []byte, etag string) (string, error) {
	b.lock.Lock()
	defer b.lock.Unlock()
	object, exists := b.objects[key]
	if !b.ignoreConditions && (etag != object.ETag || (etag == "" && exists)) {
		return "", fmt.Errorf("%w: %s", store.ErrConflict, key)
	}
	return b.write(key, body), nil
}

// Object is the object at key and whether it exists.
func (b *Objects) Object(key string) ([]byte, bool) {
	b.lock.Lock()
	defer b.lock.Unlock()
	object, ok := b.objects[key]
	return object.Body, ok
}

// Write writes the object at key as someone editing the bucket by hand
// would: blindly, with no condition.
func (b *Objects) Write(key string, body []byte) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.write(key, body)
}

func (b *Objects) write(key string, body []byte) string {
	object := s3.Object{Body: body, ETag: etagOf(body)}
	b.objects[key] = object
	return object.ETag
}

// IgnoreConditions makes every write blind, as a service that does not
// know If-Match and If-None-Match is.
func (b *Objects) IgnoreConditions() {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.ignoreConditions = true
}

// etagOf is a tag that changes with the content, in quotes as S3's are.
// S3 uses the MD5 of an object in one part; any hash will do here.
func etagOf(body []byte) string {
	sum := sha256.Sum256(body)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}
