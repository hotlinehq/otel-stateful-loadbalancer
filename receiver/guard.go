// Package receiver is the guard a stateful service puts in front of its
// OTLP handler (docs/spec.md, "Normal work"; decisions 8 and 9 in
// docs/decisions/store.md). It refuses versions below its floor, answers
// fence calls from the proposer, and starts closed until a fence call with
// its start token opens it. It never reads the store, and uses only Go's
// standard library.
package receiver

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
)

// Default header names. Both can be changed (spec rule 5); every name
// starts with x- (Peter, 2026-12-10).
const (
	DefaultVersionHeader    = "x-ring-version"
	DefaultStartTokenHeader = "x-ring-start"
)

// ErrHeaderNames refuses a header name ValidHeaderName refuses, or the
// same name twice.
var ErrHeaderNames = errors.New("the version and start token headers need two different names, each starting with x-")

// headerPrefix starts every header name this project sends.
const headerPrefix = "x-"

// ValidHeaderName says whether name can name one of this project's
// headers: it starts with x- in any case, has more after it, and has only
// the letters HTTP allows in a header name (RFC 9110, "token").
func ValidHeaderName(name string) bool {
	if len(name) <= len(headerPrefix) || !strings.EqualFold(name[:len(headerPrefix)], headerPrefix) {
		return false
	}
	for _, letter := range name {
		if !isTokenLetter(letter) {
			return false
		}
	}
	return true
}

func isTokenLetter(letter rune) bool {
	switch {
	case 'a' <= letter && letter <= 'z', 'A' <= letter && letter <= 'Z', '0' <= letter && letter <= '9':
		return true
	default:
		return strings.ContainsRune("!#$%&'*+-.^_`|~", letter)
	}
}

// Guard holds one receiver's floor and start token. One Guard serves every
// handler it wraps, so a receiver with several handlers has one floor.
type Guard struct {
	versionHeader string
	tokenHeader   string
	// token is picked at start and never changes: a new start is a new
	// Guard with a new token.
	token string

	// passing is held for reading by each request from the moment it is
	// let through until the service has answered it, and for writing by a
	// fence call. So a fence call answers only after every request let
	// through before it has been saved: the old owner's last save comes
	// before the new owner's first (docs/spec.md, "Why it is safe").
	passing sync.RWMutex

	lock sync.Mutex
	// floor is the lowest version accepted; it only goes up.
	floor ring.Version
	// closed is true from the start until a fence call with token opens
	// the guard. A closed guard refuses every versioned request.
	closed bool
}

// NewGuard starts a guard: closed, floor 0, with a new random start token.
func NewGuard(versionHeader, tokenHeader string) (*Guard, error) {
	if !ValidHeaderName(versionHeader) || !ValidHeaderName(tokenHeader) ||
		http.CanonicalHeaderKey(versionHeader) == http.CanonicalHeaderKey(tokenHeader) {
		return nil, ErrHeaderNames
	}
	return &Guard{
		versionHeader: versionHeader,
		tokenHeader:   tokenHeader,
		token:         rand.Text(),
		closed:        true,
	}, nil
}

// Wrap puts the guard in front of next. A request without the version
// header passes (spec rule 6). A request with an empty body is a fence
// call: the guard answers it, once the requests already let through have
// finished, and never passes it on. Any other request passes only at or
// above the floor, and raises it.
func (g *Guard) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		values := r.Header.Values(g.versionHeader)
		if len(values) == 0 {
			next.ServeHTTP(w, r)
			return
		}
		if len(values) > 1 {
			http.Error(w, "more than one "+g.versionHeader+" header", http.StatusBadRequest)
			return
		}
		v, err := ring.ParseVersion(values[0])
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		empty, err := emptyBody(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if empty {
			g.passing.Lock()
			status := g.fence(v, r.Header.Get(g.tokenHeader))
			g.passing.Unlock()
			g.answer(w, status)
			return
		}
		g.passing.RLock()
		defer g.passing.RUnlock()
		if status := g.admit(v); status != http.StatusOK {
			g.answer(w, status)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// emptyBody reports whether the request has no body. A request the
// Collector has unpacked (sent compressed) arrives with an unknown length,
// so such a request is read one byte ahead, and that byte is put back for
// the service.
func emptyBody(r *http.Request) (bool, error) {
	if r.ContentLength >= 0 {
		return r.ContentLength == 0, nil
	}
	first := make([]byte, 1)
	_, err := io.ReadFull(r.Body, first)
	if errors.Is(err, io.EOF) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(first), r.Body), r.Body}
	return false, nil
}

// fence raises the floor to v and answers 200. While closed, a call with
// the start token also opens the guard, one with another token is refused
// and changes nothing, and one with no token leaves it closed.
func (g *Guard) fence(v ring.Version, token string) int {
	g.lock.Lock()
	defer g.lock.Unlock()
	if g.closed && token != "" && token != g.token {
		return http.StatusServiceUnavailable
	}
	g.floor = max(g.floor, v)
	if token == g.token {
		g.closed = false
	}
	return http.StatusOK
}

// admit refuses a data request while closed or below the floor, and
// otherwise raises the floor to v.
func (g *Guard) admit(v ring.Version) int {
	g.lock.Lock()
	defer g.lock.Unlock()
	if g.closed || v < g.floor {
		return http.StatusServiceUnavailable
	}
	g.floor = max(g.floor, v)
	return http.StatusOK
}

// answer writes the guard's own reply. While closed it names the start
// token, so the proposer can open the guard.
func (g *Guard) answer(w http.ResponseWriter, status int) {
	g.lock.Lock()
	closed := g.closed
	g.lock.Unlock()
	if closed {
		w.Header().Set(g.tokenHeader, g.token)
	}
	w.WriteHeader(status)
}
