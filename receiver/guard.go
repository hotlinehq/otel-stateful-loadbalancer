// Package receiver is the guard a stateful service puts in front of its
// OTLP handler (docs/spec.md, "Normal work"; decisions 8 and 9 in
// docs/decisions/store.md). It refuses versions below its floor, answers
// fence calls from the proposer, and starts closed until a fence call with
// its start token opens it. Every answer names its floor (decision 24), and
// while closed its start token. A data request or probe call that names a
// start token gets the guard's own named back, open or closed, and a data
// request naming another is refused, so a sender that keeps parts replays
// them before any new one (exporter decisions 36 and 38). It never reads
// the store, and uses only Go's standard library.
package receiver

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"strconv"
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
var ErrHeaderNames = errors.New("the version and start token headers need two different names, each starting with x- and having only letters, digits, dashes, underscores and dots")

// headerPrefix starts every header name this project sends.
const headerPrefix = "x-"

// ValidHeaderName says whether name can name one of this project's
// headers: it starts with x- in any case, has more after it, and has only
// letters, digits, -, _ and . (Peter, 2026-12-10). These are the letters
// both an HTTP header and gRPC metadata allow, so one name works over both.
// A name ending in -bin is refused too: gRPC sends its values encoded,
// where HTTP sends them as they are.
func ValidHeaderName(name string) bool {
	lower := strings.ToLower(name)
	if len(lower) <= len(headerPrefix) || !strings.HasPrefix(lower, headerPrefix) || strings.HasSuffix(lower, "-bin") {
		return false
	}
	for _, letter := range lower {
		if !isNameLetter(letter) {
			return false
		}
	}
	return true
}

func isNameLetter(letter rune) bool {
	return 'a' <= letter && letter <= 'z' || '0' <= letter && letter <= '9' || strings.ContainsRune("-_.", letter)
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

// Fence answers a fence call at v, carrying token or "": it waits until the
// requests already let through have finished, then raises the floor to v.
// While closed, the start token also opens the guard; another token is
// refused and changes nothing. False means refused.
func (g *Guard) Fence(v ring.Version, token string) bool {
	g.passing.Lock()
	defer g.passing.Unlock()
	return g.fence(v, token) == http.StatusOK
}

// Floor gives the lowest version the guard accepts now.
func (g *Guard) Floor() ring.Version {
	g.lock.Lock()
	defer g.lock.Unlock()
	return g.floor
}

// Admit lets a data request at v through, or refuses it while closed or
// below the floor. A request let through raises the floor to v, and holds
// back fence calls until it calls done, after the service has answered it.
func (g *Guard) Admit(v ring.Version) (done func(), ok bool) {
	return g.AdmitNamingToken(v, "")
}

// AdmitNamingToken is Admit for a data request that names the start token
// its sender last read, or "" for none. A token other than this guard's
// own is refused: the sender has not replayed to this start yet. "" is
// let through as by Admit.
func (g *Guard) AdmitNamingToken(v ring.Version, token string) (done func(), ok bool) {
	g.passing.RLock()
	if g.admit(v, token) != http.StatusOK {
		g.passing.RUnlock()
		return nil, false
	}
	return g.passing.RUnlock, true
}

// AnswerToken gives the start token an answer names: the guard's own when
// the call named one, as a sender that keeps parts does, open or closed;
// else as ClosedToken, the token only while closed.
func (g *Guard) AnswerToken(callNamedOne bool) string {
	if callNamedOne {
		return g.token
	}
	return g.ClosedToken()
}

// ClosedToken gives the start token while the guard is closed, so every
// answer can name it to the proposer, and "" once it is open.
func (g *Guard) ClosedToken() string {
	g.lock.Lock()
	defer g.lock.Unlock()
	if g.closed {
		return g.token
	}
	return ""
}

// Wrap puts the guard in front of next. A request without the version
// header passes (spec rule 6). A request with an empty body is a fence
// call: the guard answers it, once the requests already let through have
// finished, and never passes it on. Any other request passes only at or
// above the floor, and raises it.
func (g *Guard) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		named := r.Header.Get(g.tokenHeader)
		values := r.Header.Values(g.versionHeader)
		if len(values) == 0 {
			g.nameFloorAndToken(w.Header(), named)
			next.ServeHTTP(w, r)
			return
		}
		if len(values) > 1 {
			g.refuseBadRequest(w, "more than one "+g.versionHeader+" header")
			return
		}
		v, err := ring.ParseVersion(values[0])
		if err != nil {
			g.refuseBadRequest(w, err.Error())
			return
		}
		empty, err := emptyBody(r)
		if err != nil {
			g.refuseBadRequest(w, err.Error())
			return
		}
		if empty {
			// A fence call's answer names the token only while closed, as
			// before: the proposer reads a named token as "closed".
			g.answer(w, g.Fence(v, named), "")
			return
		}
		done, ok := g.AdmitNamingToken(v, named)
		if !ok {
			g.answer(w, false, named)
			return
		}
		defer done()
		g.nameFloorAndToken(w.Header(), named)
		next.ServeHTTP(w, r)
	})
}

// nameFloorAndToken puts the floor in the version header of an answer, so every
// answer says how far the receiver has gone (decision 24). A header
// carries no 0, so a guard that has seen no version names none. While
// closed it names the start token too, so the proposer can open the guard
// from any answer, a probe call's included: an empty request without the
// version header, which passes to the service. When the call named a
// token, it names its own, open or closed.
func (g *Guard) nameFloorAndToken(header http.Header, named string) {
	if floor := g.Floor(); floor > 0 {
		header.Set(g.versionHeader, strconv.FormatUint(uint64(floor), 10))
	}
	if token := g.AnswerToken(named != ""); token != "" {
		header.Set(g.tokenHeader, token)
	}
}

// refuseBadRequest answers 400, naming the floor.
func (g *Guard) refuseBadRequest(w http.ResponseWriter, why string) {
	g.nameFloorAndToken(w.Header(), "")
	http.Error(w, why, http.StatusBadRequest)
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

// admit refuses a data request while closed, below the floor, or naming
// a start token other than its own, and otherwise raises the floor to v.
func (g *Guard) admit(v ring.Version, token string) int {
	g.lock.Lock()
	defer g.lock.Unlock()
	if g.closed || v < g.floor || (token != "" && token != g.token) {
		return http.StatusServiceUnavailable
	}
	g.floor = max(g.floor, v)
	return http.StatusOK
}

// answer writes the guard's own reply: 200, or 503 when refused, naming
// its floor, and its start token as nameFloorAndToken does.
func (g *Guard) answer(w http.ResponseWriter, ok bool, named string) {
	g.nameFloorAndToken(w.Header(), named)
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}
