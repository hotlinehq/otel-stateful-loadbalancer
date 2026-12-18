package e2e_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cucumber/godog"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
)

func recordSteps(sc *godog.ScenarioContext, sut func() *recordsSUT) {
	sc.Step(`^records flow through both senders$`, func() error { return sut().Flow() })
	sc.Step(`^the records stop$`, func() { sut().Stop() })
	sc.Step(`^sender "(\w+)" refuses records, as its queue is full$`, func(name string) error { return sut().WaitRefused(name) })
	sc.Step(`^sender "(\w+)" accepts records again$`, func(name string) error { return sut().WaitAcceptedAgain(name) })
	sc.Step(`^every accepted record arrives$`, func() error { return sut().EveryAcceptedArrives() })
	sc.Step(`^no key is accepted by an older owner$`, func() error { return sut().NoOlderOwner() })
}

// The records' shape: each call holds 200 records over 4 of 16 keys, so a
// ring change moves some keys, and one sender's queue of 1 MiB a shard
// fills in seconds while no receiver answers.
const (
	recordsPerCall = 200
	keys           = 16
	keysPerCall    = 4
	callEvery      = 10 * time.Millisecond
)

// recordsSUT sends numbered records through every sender, one call after
// another, and keeps which records a sender answered with success: those
// must all arrive.
type recordsSUT struct {
	senders   *sendersSUT
	receivers *receiversSUT
	maker     *batch.Maker
	client    *http.Client
	accepted  *batch.RecordSet

	lock    sync.Mutex
	refused map[string]*atomic.Bool
	// calls counts, per sender, the calls it answered with success.
	calls   map[string]*atomic.Int64
	stop    chan struct{}
	flowing sync.WaitGroup
}

func forRecords(senders *sendersSUT, receivers *receiversSUT) *recordsSUT {
	// Records are logs; the shape is fixed and valid, so it cannot fail.
	maker, _ := batch.NewMaker(batch.Logs, recordsPerCall, keys, keysPerCall)
	return &recordsSUT{
		senders: senders, receivers: receivers, maker: maker, accepted: batch.NewRecordSet(),
		// A frozen sender never answers: a call gives up after 2 seconds.
		client:  &http.Client{Timeout: 2 * time.Second},
		refused: map[string]*atomic.Bool{}, calls: map[string]*atomic.Int64{}, stop: make(chan struct{}),
	}
}

// Flow starts a flow of records through every sender started so far,
// until the scenario checks what arrived.
func (s *recordsSUT) Flow() error {
	for _, name := range s.senders.Names() {
		refused, calls := &atomic.Bool{}, &atomic.Int64{}
		s.lock.Lock()
		s.refused[name], s.calls[name] = refused, calls
		s.lock.Unlock()
		s.flowing.Add(1)
		// uncaught: a test's sender of records; a panic fails the run.
		go func() {
			defer s.flowing.Done()
			s.send(s.senders.LogsURL(name), refused, calls)
		}()
	}
	return nil
}

func (s *recordsSUT) send(url string, refused *atomic.Bool, calls *atomic.Int64) {
	every := time.NewTicker(callEvery)
	defer every.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-every.C:
		}
		body, first := s.maker.Make(time.Now())
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			continue
		}
		request.Header.Set("Content-Type", "application/x-protobuf")
		answer, err := s.client.Do(request)
		if err != nil {
			continue
		}
		_ = answer.Body.Close()
		switch answer.StatusCode {
		case http.StatusOK:
			s.accepted.SeeBatch(first, recordsPerCall)
			calls.Add(1)
		case http.StatusServiceUnavailable, http.StatusTooManyRequests:
			refused.Store(true)
		}
	}
}

// WaitRefused waits until the sender name refuses records.
func (s *recordsSUT) WaitRefused(name string) error {
	s.lock.Lock()
	refused := s.refused[name]
	s.lock.Unlock()
	return waitFor(90*time.Second, "sender "+name+" to refuse records", refused.Load)
}

// WaitAcceptedAgain waits until the sender name answers a call with
// success after this step began.
func (s *recordsSUT) WaitAcceptedAgain(name string) error {
	s.lock.Lock()
	calls := s.calls[name]
	s.lock.Unlock()
	before := calls.Load()
	return waitFor(30*time.Second, "sender "+name+" to accept records again", func() bool { return calls.Load() > before })
}

// Stop ends every flow, and waits for the calls under way.
func (s *recordsSUT) Stop() {
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	s.flowing.Wait()
}

// EveryAcceptedArrives stops the flows, then waits until every record a
// sender accepted has arrived at a receiver.
func (s *recordsSUT) EveryAcceptedArrives() error {
	s.Stop()
	if s.accepted.Count() == 0 {
		return errNoRecords
	}
	err := waitFor(3*time.Minute, "every accepted record to arrive", func() bool {
		return s.accepted.Missing(s.receivers.Delivered()) == 0
	})
	if err != nil {
		return fmt.Errorf("%w: %w: %d of %d", errLost, err, s.accepted.Missing(s.receivers.Delivered()), s.accepted.Count())
	}
	return nil
}

// NoOlderOwner checks that no receiver accepted a key at a ring version
// below one another receiver had already accepted it at.
func (s *recordsSUT) NoOlderOwner() error {
	if report := s.receivers.Report(); report.OlderOwner != 0 {
		return fmt.Errorf("%w: %d of them, %+v", errOlderOwner, report.OlderOwner, report)
	}
	return nil
}
