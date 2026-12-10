package discovery_test

import (
	"context"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/discovery"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// lookupTimeout gives up each DNS lookup of these tests after 20
// milliseconds.
const lookupTimeout = 20 * time.Millisecond

// followedSUT is the part every kind of discovery shares: one lookup,
// followed every 5 milliseconds.
// Each kind's SUT embeds it and adds the fake its lookup reads.
type followedSUT struct {
	receivers *discovery.Receivers
	logs      *observer.ObservedLogs
	logger    *zap.Logger
	stop      context.CancelFunc
	done      chan struct{}
}

func forLookup(lookup discovery.Lookup) *followedSUT {
	core, logs := observer.New(zap.InfoLevel)
	return &followedSUT{receivers: discovery.New(lookup, 5*time.Millisecond), logs: logs, logger: zap.New(core)}
}

func (s *followedSUT) Wanted() []string { return s.receivers.Wanted() }

func (s *followedSUT) Gone(names ...string) []string {
	gone, err := s.receivers.Gone(context.Background(), names)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return gone
}

// Follow looks up every 5 milliseconds until StopFollowing, or the end of
// the test.
func (s *followedSUT) Follow() {
	run, stop := context.WithCancel(context.Background())
	s.stop, s.done = stop, make(chan struct{})
	go func() {
		defer close(s.done)
		s.receivers.Follow(run, s.logger)
	}()
	DeferCleanup(s.StopFollowing)
}

// StopFollowing ends Follow and waits until it has returned.
func (s *followedSUT) StopFollowing() {
	s.stop()
	<-s.done
}

// Stopped says Follow has returned.
func (s *followedSUT) Stopped() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// Failures lists the error of each failed lookup that was logged.
func (s *followedSUT) Failures() []string {
	var failures []string
	for _, entry := range s.logs.FilterMessage("a lookup of the receivers failed; the last good list stays").All() {
		failures = append(failures, entry.ContextMap()["error"].(string))
	}
	return failures
}
