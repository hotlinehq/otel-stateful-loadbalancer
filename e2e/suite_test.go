package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cucumber/godog"
)

// TestFeatures runs the fault scenarios in ./features against real sender
// processes (docs/work-plan.md, step 6; scaffold decision 10). The run is
// strict: a step without a definition fails.
//
// E2E_STORE names the store the senders share: folder (the default),
// kubernetes or s3. E2E_COLLECTOR is the Collector to run, built by
// `make load-collector`; its default is that build. E2E_FEATURES narrows
// the run to a feature file, or one scenario by its line, such as
// features/faults.feature:24.
func TestFeatures(t *testing.T) {
	kind := storeKind(os.Getenv("E2E_STORE"))
	collector, err := filepath.Abs(envOr("E2E_COLLECTOR", "../load/out/otelcol/otelcol-load"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(collector); err != nil {
		t.Fatalf("no Collector to run at %s: build it with make load-collector (%v)", collector, err)
	}
	paths := []string{"features"}
	if only := os.Getenv("E2E_FEATURES"); only != "" {
		paths = strings.Split(only, ",")
	}
	suite := godog.TestSuite{
		Name:                "faults-" + string(kind),
		ScenarioInitializer: func(sc *godog.ScenarioContext) { initializeScenario(sc, collector, kind) },
		Options: &godog.Options{
			Format:   "pretty",
			Paths:    paths,
			Strict:   true,
			TestingT: t,
		},
	}
	if suite.Run() != 0 {
		t.Fatal("feature files failed")
	}
}

func envOr(name, otherwise string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return otherwise
}

// scenario is one scenario's systems under test, one per area, each with
// its own steps.
type scenario struct {
	work      string
	ring      *ringSUT
	receivers *receiversSUT
	senders   *sendersSUT
	records   *recordsSUT
}

func initializeScenario(sc *godog.ScenarioContext, collector string, kind storeKind) {
	s := &scenario{}
	sc.Before(func(ctx context.Context, _ *godog.Scenario) (context.Context, error) {
		work, err := os.MkdirTemp("", "e2e-")
		if err != nil {
			return ctx, err
		}
		s.work = work
		s.ring, err = forStore(kind, work)
		if err != nil {
			return ctx, err
		}
		s.receivers = forReceivers(work)
		s.senders = forSenders(collector, work, s.ring, s.receivers)
		s.records = forRecords(s.senders, s.receivers)
		return ctx, nil
	})
	sc.After(func(ctx context.Context, _ *godog.Scenario, failed error) (context.Context, error) {
		s.records.Stop()
		if failed != nil {
			fmt.Println(s.senders.Logs())
		}
		s.senders.Close()
		s.receivers.Close()
		s.ring.Close()
		return ctx, os.RemoveAll(s.work)
	})
	// Each area's steps reach the area's sut of the scenario running.
	receiverSteps(sc, func() *receiversSUT { return s.receivers })
	senderSteps(sc, func() *sendersSUT { return s.senders })
	ringSteps(sc, func() *ringSUT { return s.ring })
	recordSteps(sc, func() *recordsSUT { return s.records })
}

// The errors a scenario fails with.
var (
	errTimedOut     = errors.New("timed out")
	errNoRecords    = errors.New("no sender accepted any record")
	errLost         = errors.New("accepted records were lost")
	errOlderOwner   = errors.New("records were accepted by an older owner of their key")
	errStoreKind    = errors.New("E2E_STORE must be folder, kubernetes or s3")
	errNoSender     = errors.New("no such sender")
	errStillRunning = errors.New("a sender did not end within 10 seconds of SIGKILL")
	errNoReplay     = errors.New("no record came in a call marked as a replay")
)

// waitFor checks done every 100 milliseconds until it holds, or fails
// after limit, saying what it waited for. A test never sleeps a fixed time
// and hopes (docs/flakes.md).
func waitFor(limit time.Duration, what string, done func() bool) error {
	deadline := time.After(limit)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for !done() {
		select {
		case <-deadline:
			return fmt.Errorf("%w: waited %s for %s", errTimedOut, limit, what)
		case <-tick.C:
		}
	}
	return nil
}
