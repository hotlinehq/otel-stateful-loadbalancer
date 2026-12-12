// Package run runs the load test: it starts the fake receivers, the
// Collector under test and k6, makes the faults of each line happen on
// time, reads the Collector's own numbers, and writes the results.
package run

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
)

// The setup every line shares (load/README.md).
const (
	// ReceiverCount is how many fake receivers the ring holds at the start.
	ReceiverCount = 4
	// BatchSize is the records in one call.
	BatchSize = 100
	// KeyCount is how many routing keys the records are spread over, so
	// the 64 shards fill evenly.
	KeyCount = 10_000
	// Repeats is how many times each line runs. Every repeat is kept as
	// it came; nothing is averaged.
	Repeats = 3
	// DefaultKeysPerCall is how many routing keys one call holds unless a line
	// says otherwise: a Collector agent's batch of a few apps (Q6, open).
	DefaultKeysPerCall = 10
)

// FaultKind is what happens to a receiver during a line.
type FaultKind string

// The faults a line can have.
const (
	// NoFault is a steady line.
	NoFault FaultKind = ""
	// Refuse has one receiver answer every call with 503 for a while.
	Refuse FaultKind = "refuse"
	// Stop has one receiver's process gone for a while: connections are
	// refused. It comes back closed, with a new start token.
	Stop FaultKind = "stop"
	// AddReceiver adds a receiver to the ring while the line runs: a ring
	// change under load.
	AddReceiver FaultKind = "add-receiver"
)

// Fault is what happens, to which receiver, from when to when, counted from
// the start of k6's run.
type Fault struct {
	Kind     FaultKind
	Receiver int
	From, To time.Duration
}

// Line is one measured setup: a signal at a rate for a while, perhaps with
// a fault, perhaps straight to one receiver for the baseline.
type Line struct {
	Name     string
	Signal   batch.Signal
	Rate     int // calls a second
	Duration time.Duration
	// Direct sends straight to one fake receiver, with no Collector, as
	// the baseline for the overhead.
	Direct bool
	Fault  Fault
	// ShardSizeMiB is the most one shard's queue holds; 0 keeps the
	// exporter's default, 128.
	ShardSizeMiB int
	// Repeats is how many times the line runs; 0 means Repeats.
	Repeats int
	// KeysPerBatch is how many routing keys one call holds; 0 means
	// DefaultKeysPerCall. BatchSize spreads a call over every shard.
	KeysPerBatch int
}

// ErrUnknownLine refuses a line name that is not in the list.
var ErrUnknownLine = errors.New("no line has this name")

// The rates, in calls a second. On a 4-core GitHub machine, sharing it with
// k6 and the fakes, the load balancer kept up with 10-key calls up to
// about 400 a second: at 500 the oldest record age grew to 8 seconds in 20,
// at 1000 to 31 (2026-12-12). The steady lines go up to that edge; the
// fault lines stay well below it, so what they show is the fault.
const faultRate = 200

// Lines are the lines of `make load`, in the order they run.
func Lines() []Line {
	steadyRates := []int{100, 200, 400}
	var lines []Line
	for _, signal := range []batch.Signal{batch.Logs, batch.Traces, batch.Metrics} {
		for _, rate := range steadyRates {
			lines = append(lines, Line{
				Name: fmt.Sprintf("steady-%s-%d", signal, rate), Signal: signal, Rate: rate, Duration: 20 * time.Second,
			})
		}
	}
	for _, rate := range steadyRates {
		lines = append(lines, Line{
			Name: fmt.Sprintf("direct-logs-%d", rate), Signal: batch.Logs, Rate: rate, Duration: 20 * time.Second, Direct: true,
		})
	}
	// Every call spread over every shard: each shard's worker then sends
	// and removes about one record at a time, the worst case (Q6).
	lines = append(lines, Line{
		Name: "spread-logs-50", Signal: batch.Logs, Rate: 50, Duration: 20 * time.Second, KeysPerBatch: BatchSize,
	})
	down := Fault{Receiver: 1, From: 20 * time.Second, To: 50 * time.Second}
	refuse, stop := down, down
	refuse.Kind, stop.Kind = Refuse, Stop
	full := Fault{Kind: Stop, Receiver: 1, From: 20 * time.Second, To: 80 * time.Second}
	return append(lines,
		Line{Name: "outage-refuse", Signal: batch.Logs, Rate: faultRate, Duration: 90 * time.Second, Fault: refuse},
		Line{Name: "outage-stop", Signal: batch.Logs, Rate: faultRate, Duration: 90 * time.Second, Fault: stop},
		Line{Name: "full-queue", Signal: batch.Logs, Rate: faultRate, Duration: 100 * time.Second, Fault: full, ShardSizeMiB: 1},
		Line{Name: "ring-change", Signal: batch.Logs, Rate: faultRate, Duration: 60 * time.Second,
			Fault: Fault{Kind: AddReceiver, Receiver: ReceiverCount, From: 20 * time.Second, To: 20 * time.Second}},
		Line{Name: "long", Signal: batch.Logs, Rate: faultRate, Duration: 5 * time.Minute, Repeats: 1},
	)
}

// Pick keeps the lines with the given names, in the list's order; no names
// keeps them all.
func Pick(lines []Line, names []string) ([]Line, error) {
	if len(names) == 0 {
		return lines, nil
	}
	for _, name := range names {
		if !slices.ContainsFunc(lines, func(line Line) bool { return line.Name == name }) {
			return nil, fmt.Errorf("%w: %q", ErrUnknownLine, name)
		}
	}
	var picked []Line
	for _, line := range lines {
		if slices.Contains(names, line.Name) {
			picked = append(picked, line)
		}
	}
	return picked, nil
}

// Shortened runs every line for at most limit, its fault scaled to fit, for
// a quick check that everything starts and is counted.
func Shortened(lines []Line, limit time.Duration) []Line {
	short := make([]Line, len(lines))
	for i, line := range lines {
		if line.Duration > limit {
			scale := float64(limit) / float64(line.Duration)
			line.Fault.From = time.Duration(float64(line.Fault.From) * scale)
			line.Fault.To = time.Duration(float64(line.Fault.To) * scale)
			line.Duration = limit
		}
		short[i] = line
	}
	return short
}

// KeysPerCall is how many routing keys one call of the line holds.
func (l Line) KeysPerCall() int {
	if l.KeysPerBatch > 0 {
		return l.KeysPerBatch
	}
	return DefaultKeysPerCall
}

// repeats is how many times the line runs.
func (l Line) repeats() int {
	if l.Repeats > 0 {
		return l.Repeats
	}
	return Repeats
}
