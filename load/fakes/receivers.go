// Package fakes runs the fake receivers the load test sends to: each one
// is the real receiver.Guard (the code that refuses calls from an old
// ring, docs/receiver-contract.md) in front of a handler that only counts.
// They count which records arrived, how often, and whether a key was
// accepted by an older owner after a newer one, and can be told to refuse
// or to stop for a while, as a receiver that is down.
package fakes

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
)

// maxBody is the most one call may carry once unpacked. The load
// balancer's parts are far smaller; a bigger one is a bug.
const maxBody = 64 << 20

// Report is what the receivers counted since they started or were reset.
type Report struct {
	// Delivered is how many different records arrived.
	Delivered int64 `json:"delivered"`
	// Twice is how many times a record arrived again.
	Twice int64 `json:"twice"`
	// OlderOwner is how many records were accepted at a ring version
	// below one another receiver already accepted their key at: two
	// owners of one key. It must be 0.
	OlderOwner int64 `json:"older_owner"`
	// PerReceiver is the records each receiver accepted, repeats counted.
	PerReceiver []int64 `json:"per_receiver"`
}

// Receivers is a group of fake receivers, each on its own port.
type Receivers struct {
	versionHeader, tokenHeader string
	fakes                      []*fake
	ledger                     *ledger
}

// fake is one receiver. Its server and guard change when it restarts.
type fake struct {
	address  string
	refusing atomic.Bool
	accepted atomic.Int64

	lock   sync.Mutex
	server *http.Server
	guard  *receiver.Guard
}

// StartReceivers starts n receivers on free local ports, each closed until
// the load balancer's proposer opens it.
func StartReceivers(n int, versionHeader, tokenHeader string) (*Receivers, error) {
	r := &Receivers{versionHeader: versionHeader, tokenHeader: tokenHeader, ledger: newLedger()}
	for range n {
		listener, err := listen("127.0.0.1:0")
		if err != nil {
			r.Close()
			return nil, err
		}
		f := &fake{address: listener.Addr().String()}
		r.fakes = append(r.fakes, f)
		if err := r.serve(f, listener); err != nil {
			r.Close()
			return nil, err
		}
	}
	return r, nil
}

// serve starts f on listener with a new guard: closed, floor 0, a new
// start token, as a receiver that just started.
func (r *Receivers) serve(f *fake, listener net.Listener) error {
	guard, err := receiver.NewGuard(r.versionHeader, r.tokenHeader)
	if err != nil {
		_ = listener.Close()
		return err
	}
	server := &http.Server{
		Handler:           r.refusing(f, guard.Wrap(r.counting(f))),
		ReadHeaderTimeout: 5 * time.Second,
	}
	f.lock.Lock()
	f.server, f.guard = server, guard
	f.lock.Unlock()
	// uncaught: a test tool; a panic here should stop the run loudly.
	go func() { _ = server.Serve(listener) }()
	return nil
}

func listen(address string) (net.Listener, error) {
	var config net.ListenConfig
	return config.Listen(context.Background(), "tcp", address)
}

// Addresses are the receivers' URLs, as the exporter's static list takes
// them.
func (r *Receivers) Addresses() []string {
	addresses := make([]string, len(r.fakes))
	for i, f := range r.fakes {
		addresses[i] = "http://" + f.address
	}
	return addresses
}

// Opened counts the receivers whose guard the proposer has opened.
func (r *Receivers) Opened() int {
	opened := 0
	for _, f := range r.fakes {
		f.lock.Lock()
		if f.server != nil && f.guard.ClosedToken() == "" {
			opened++
		}
		f.lock.Unlock()
	}
	return opened
}

// Refuse makes receiver i answer every call with 503, or stops that.
func (r *Receivers) Refuse(i int, on bool) { r.fakes[i].refusing.Store(on) }

// Stop closes receiver i and every connection to it, so calls are refused
// as if its process were gone.
func (r *Receivers) Stop(i int) {
	f := r.fakes[i]
	f.lock.Lock()
	defer f.lock.Unlock()
	if f.server != nil {
		_ = f.server.Close()
		f.server = nil
	}
}

// Restart starts receiver i again on its address, closed, with a new start
// token, as a restarted process. The address can stay taken for a moment
// after Stop, so it tries again for up to restartLimit.
func (r *Receivers) Restart(i int) error {
	f := r.fakes[i]
	deadline := time.Now().Add(restartLimit)
	for {
		listener, err := listen(f.address)
		if err == nil {
			return r.serve(f, listener)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("restart receiver %d on %s: %w", i, f.address, err)
		}
		time.Sleep(restartStep)
	}
}

// How long and how often Restart tries to take its address again.
const (
	restartLimit = 10 * time.Second
	restartStep  = 100 * time.Millisecond
)

// Delivered is the set of records that arrived.
func (r *Receivers) Delivered() *batch.RecordSet { return r.ledger.delivered() }

// Report is what the receivers counted.
func (r *Receivers) Report() Report {
	report := r.ledger.report()
	for _, f := range r.fakes {
		report.PerReceiver = append(report.PerReceiver, f.accepted.Load())
	}
	return report
}

// Reset forgets what was counted, before the next repeat.
func (r *Receivers) Reset() {
	r.ledger.reset()
	for _, f := range r.fakes {
		f.accepted.Store(0)
	}
}

// Close stops every receiver.
func (r *Receivers) Close() {
	for i := range r.fakes {
		r.Stop(i)
	}
}

func (r *Receivers) refusing(f *fake, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if f.refusing.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, req)
	})
}

// counting reads the records of a data call and counts them. The guard has
// already let it through, so its version is at or above the floor.
func (r *Receivers) counting(f *fake) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		signal, err := batch.ParseSignal(strings.TrimPrefix(req.URL.Path, "/v1/"))
		if err != nil {
			http.NotFound(w, req)
			return
		}
		body, err := readBody(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// No version is a call straight from k6, for the direct baseline:
		// it counts as version 0, which never makes an older owner.
		var version ring.Version
		if header := req.Header.Get(r.versionHeader); header != "" {
			version, _ = ring.ParseVersion(header) // the guard has checked it
		}
		var records []record
		if err := batch.Read(signal, body, func(seq, key int64) { records = append(records, record{seq, key}) }); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.ledger.accept(f, version, records)
		f.accepted.Add(int64(len(records)))
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	})
}

var errBodyTooLarge = errors.New("body larger than 64 MiB")

func readBody(req *http.Request) ([]byte, error) {
	var from io.Reader = req.Body
	if req.Header.Get("Content-Encoding") == "gzip" {
		unpacked, err := gzip.NewReader(req.Body)
		if err != nil {
			return nil, err
		}
		from = unpacked
	}
	body, err := io.ReadAll(io.LimitReader(from, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBody {
		return nil, errBodyTooLarge
	}
	return body, nil
}

type record struct{ seq, key int64 }

// ledger is what every receiver saw, together, so a key accepted by two
// receivers is found.
type ledger struct {
	lock       sync.Mutex
	seen       *batch.RecordSet
	twice      int64
	olderOwner int64
	// newest is, per key, the highest ring version a receiver accepted it
	// at, and that receiver.
	newest map[int64]keyOwner
}

type keyOwner struct {
	version ring.Version
	owner   *fake
}

func newLedger() *ledger { return &ledger{seen: batch.NewRecordSet(), newest: map[int64]keyOwner{}} }

func (l *ledger) accept(f *fake, version ring.Version, records []record) {
	l.lock.Lock()
	defer l.lock.Unlock()
	for _, r := range records {
		if !l.seen.See(r.seq) {
			l.twice++
		}
		newest, known := l.newest[r.key]
		switch {
		case !known || version > newest.version:
			l.newest[r.key] = keyOwner{version: version, owner: f}
		case version <= newest.version && version > 0 && newest.owner != f:
			// Below the newest version, or at it on another receiver:
			// two owners of one key.
			l.olderOwner++
		}
	}
}

func (l *ledger) delivered() *batch.RecordSet {
	l.lock.Lock()
	defer l.lock.Unlock()
	return l.seen
}

func (l *ledger) report() Report {
	l.lock.Lock()
	defer l.lock.Unlock()
	return Report{Delivered: l.seen.Count(), Twice: l.twice, OlderOwner: l.olderOwner}
}

func (l *ledger) reset() {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.seen, l.twice, l.olderOwner, l.newest = batch.NewRecordSet(), 0, 0, map[int64]keyOwner{}
}
