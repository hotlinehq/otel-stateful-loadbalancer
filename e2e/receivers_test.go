package e2e_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cucumber/godog"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/fakes"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
)

func receiverSteps(sc *godog.ScenarioContext, sut func() *receiversSUT) {
	sc.Step(`^(\d+) receivers, of which the first (\d+) are listed$`, func(n, listed int) error { return sut().Start(n, listed) })
	sc.Step(`^receiver (\d+) is added to the list$`, func(i int) error { return sut().List(i) })
	sc.Step(`^receiver (\d+) answers every call with 503$`, func(i int) { sut().Refuse(i, true) })
	sc.Step(`^receiver (\d+) answers again$`, func(i int) { sut().Refuse(i, false) })
	sc.Step(`^receiver (\d+) is restarted$`, func(i int) error { return sut().Restart(i) })
	sc.Step(`^every receiver is stopped$`, func() { sut().StopAll() })
	sc.Step(`^every receiver is started again$`, func() error { return sut().StartAll() })
	sc.Step(`^receiver (\d+) accepts records$`, func(i int) error { return sut().WaitAccepts(i) })
	sc.Step(`^every receiver holds every record of the keys it owns$`, func() error { return sut().WaitOwnersHold() })
	sc.Step(`^records were sent again as replays$`, func() error { return sut().Replayed() })
}

// receiversSUT is the fake receivers (load/fakes): the real receiver
// guard in front of a counter that knows which records arrived and
// whether a key was accepted by an older owner. The senders find them in
// a file the test rewrites, numbered from 1 in the scenarios.
type receiversSUT struct {
	file    string
	running *fakes.Receivers
	listed  []int
}

func forReceivers(work string) *receiversSUT {
	return &receiversSUT{file: filepath.Join(work, "receivers.yaml")}
}

// Start starts n receivers, closed until a proposer opens them, and lists
// the first listed of them.
func (s *receiversSUT) Start(n, listed int) error {
	running, err := fakes.StartReceivers(n, receiver.DefaultVersionHeader, receiver.DefaultStartTokenHeader)
	if err != nil {
		return err
	}
	s.running = running
	for i := 1; i <= listed; i++ {
		s.listed = append(s.listed, i)
	}
	return s.writeList()
}

// List adds receiver i to the list, which starts a ring change.
func (s *receiversSUT) List(i int) error {
	s.listed = append(s.listed, i)
	return s.writeList()
}

// writeList writes the list whole under another name, then renames it, so
// a sender never reads half of it.
func (s *receiversSUT) writeList() error {
	addresses := s.running.Addresses()
	var text strings.Builder
	text.WriteString("receivers:\n")
	for _, i := range s.listed {
		text.WriteString("  - " + addresses[i-1] + "\n")
	}
	text.WriteString("...\n")
	if err := os.WriteFile(s.file+".new", []byte(text.String()), 0o600); err != nil {
		return err
	}
	return os.Rename(s.file+".new", s.file)
}

// File is the list the senders read.
func (s *receiversSUT) File() string { return s.file }

func (s *receiversSUT) Refuse(i int, on bool) { s.running.Refuse(i-1, on) }

// Restart stops receiver i and starts it again, closed, with a new start
// token, as a restarted process.
func (s *receiversSUT) Restart(i int) error {
	s.running.Stop(i - 1)
	return s.running.Restart(i - 1)
}

func (s *receiversSUT) StopAll() {
	for i := range s.running.Addresses() {
		s.running.Stop(i)
	}
}

func (s *receiversSUT) StartAll() error {
	for i := range s.running.Addresses() {
		if err := s.running.Restart(i); err != nil {
			return err
		}
	}
	return nil
}

// WaitOpened waits until n receivers are open: a proposer has written a
// ring with them and opened each with its start token.
func (s *receiversSUT) WaitOpened(n int) error {
	return waitFor(30*time.Second, "the proposer to open the receivers", func() bool { return s.running.Opened() == n })
}

// WaitAccepts waits until receiver i has accepted records: the keys that
// moved to it reach it.
func (s *receiversSUT) WaitAccepts(i int) error {
	return waitFor(30*time.Second, fmt.Sprintf("receiver %d to accept records", i), func() bool {
		return s.running.Report().PerReceiver[i-1] > 0
	})
}

// WaitOwnersHold waits until each key's owner holds, since it last
// started, every record of the key that arrived anywhere: replays have
// rebuilt what a restart emptied or a move left behind (exporter decision
// 36).
func (s *receiversSUT) WaitOwnersHold() error {
	err := waitFor(time.Minute, "every owner to hold the records of its keys", func() bool { return s.running.OwnersLack() == 0 })
	if err != nil {
		return fmt.Errorf("%w: %d records missing at their owner", err, s.running.OwnersLack())
	}
	return nil
}

// Replayed checks that some records came in calls marked as a replay.
func (s *receiversSUT) Replayed() error {
	if s.running.Report().Replayed == 0 {
		return errNoReplay
	}
	return nil
}

// Report is what the receivers counted.
func (s *receiversSUT) Report() fakes.Report { return s.running.Report() }

// Delivered is the set of records that arrived.
func (s *receiversSUT) Delivered() *batch.RecordSet { return s.running.Delivered() }

func (s *receiversSUT) Close() {
	if s.running != nil {
		s.running.Close()
	}
}
