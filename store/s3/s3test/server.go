// Package s3test is a fake S3 service for tests (docs/decisions/scaffold.md,
// decision 9; store decision 29). It answers, over plain HTTP and with
// path-style addresses (/bucket/key), only the calls the S3 store makes:
// GET of an object, with If-None-Match, and PUT of an object, with
// If-Match or If-None-Match: *. Like S3, it gives each stored copy an ETag
// that changes with its content, answers 304 when nothing changed, 404 for
// no object or another bucket, and 412 when a condition fails. Unlike S3, an If-Match on an
// object that does not exist answers 412, not 404. It checks that each call is
// signed with the expected key and that the body is the one signed for,
// but not the signature itself: AWS's published examples test that. It
// can also misbehave on purpose, as some services do. Production code
// never imports it.
package s3test

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
)

// Server is the fake S3 service, holding one bucket.
type Server struct {
	server *httptest.Server
	bucket string
	keyID  string
	token  string

	lock    sync.Mutex
	objects map[string]stored
	// ignoreConditions writes as a service that does not know the
	// condition headers does: blindly.
	ignoreConditions bool
	// refusals is how many of the next conditional writes answer refusal
	// and write nothing, as S3 answers 409 or 404 when a delete raced a
	// conditional write.
	refusals int
	refusal  int
	// failing answers every call with 503.
	failing bool
	// calls counts every call, answered or not, so a test can wait for
	// the store to try again.
	calls atomic.Int64
}

type stored struct {
	body []byte
	etag string
}

// Start starts a fake S3 service with one empty bucket, which accepts
// calls signed with keyID and, when token is not empty, that session
// token. Close stops it.
func Start(bucket, keyID, token string) *Server {
	s := &Server{bucket: bucket, keyID: keyID, token: token, objects: map[string]stored{}}
	s.server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// URL is the service's address, such as http://127.0.0.1:41234.
func (s *Server) URL() string { return s.server.URL }

// Close stops the service.
func (s *Server) Close() { s.server.Close() }

// Object is the object at key and whether it exists.
func (s *Server) Object(key string) ([]byte, bool) {
	s.lock.Lock()
	defer s.lock.Unlock()
	object, ok := s.objects[key]
	return object.body, ok
}

// Write writes the object at key as someone editing the bucket by hand
// would: blindly, with no condition.
func (s *Server) Write(key string, body []byte) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.objects[key] = stored{body: body, etag: etagOf(body)}
}

// IgnoreConditions makes every write blind, as a service that does not
// know If-Match and If-None-Match is.
func (s *Server) IgnoreConditions() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.ignoreConditions = true
}

// RefuseNextConditionalWrites makes the next n writes with If-Match or
// If-None-Match answer status and write nothing.
func (s *Server) RefuseNextConditionalWrites(n, status int) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.refusals, s.refusal = n, status
}

// Fail makes every call answer 503 until Recover.
func (s *Server) Fail() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.failing = true
}

// Recover answers calls again.
func (s *Server) Recover() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.failing = false
}

// Calls counts the calls so far, answered or not.
func (s *Server) Calls() int64 { return s.calls.Load() }

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	s.calls.Add(1)
	key, inBucket := strings.CutPrefix(r.URL.Path, "/"+s.bucket+"/")
	body, err := io.ReadAll(r.Body)
	switch {
	case !inBucket:
		answer(w, http.StatusNotFound, "NoSuchBucket")
	case err != nil || key == "":
		answer(w, http.StatusBadRequest, "InvalidRequest")
	case !s.signedForUs(r, body):
		answer(w, http.StatusForbidden, "AccessDenied")
	case r.Method == http.MethodGet:
		s.get(w, r, key)
	case r.Method == http.MethodPut:
		s.put(w, r, key, body)
	default:
		answer(w, http.StatusMethodNotAllowed, "MethodNotAllowed")
	}
}

// signedForUs says whether the call is signed with the service's key and
// session token, for the body it carries.
func (s *Server) signedForUs(r *http.Request, body []byte) bool {
	sum := sha256.Sum256(body)
	return strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential="+s.keyID+"/") &&
		r.Header.Get("X-Amz-Content-Sha256") == hex.EncodeToString(sum[:]) &&
		r.Header.Get("X-Amz-Security-Token") == s.token
}

func (s *Server) get(w http.ResponseWriter, r *http.Request, key string) {
	s.lock.Lock()
	object, ok := s.objects[key]
	failing := s.failing
	s.lock.Unlock()
	switch {
	case failing:
		answer(w, http.StatusServiceUnavailable, "SlowDown")
	case !ok:
		answer(w, http.StatusNotFound, "NoSuchKey")
	case r.Header.Get("If-None-Match") == object.etag:
		w.Header().Set("ETag", object.etag)
		w.WriteHeader(http.StatusNotModified)
	default:
		w.Header().Set("ETag", object.etag)
		_, _ = w.Write(object.body)
	}
}

func (s *Server) put(w http.ResponseWriter, r *http.Request, key string, body []byte) {
	s.lock.Lock()
	defer s.lock.Unlock()
	object, exists := s.objects[key]
	ifMatch, ifNoneMatch := r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
	switch {
	case s.failing:
		answer(w, http.StatusServiceUnavailable, "SlowDown")
		return
	case s.refusals > 0 && (ifMatch != "" || ifNoneMatch != ""):
		s.refusals--
		answer(w, s.refusal, "Refused")
		return
	case s.ignoreConditions:
	case ifMatch != "" && ifMatch != object.etag, ifNoneMatch == "*" && exists:
		answer(w, http.StatusPreconditionFailed, "PreconditionFailed")
		return
	}
	s.objects[key] = stored{body: body, etag: etagOf(body)}
	w.Header().Set("ETag", s.objects[key].etag)
}

// etagOf is a tag that changes with the content, in quotes as S3's are.
// S3 uses the MD5 of an object in one part; any hash will do here.
func etagOf(body []byte) string {
	sum := sha256.Sum256(body)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}

// answer writes an S3 error, as XML with its code.
func answer(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, "<Error><Code>"+code+"</Code></Error>")
}
