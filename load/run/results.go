package run

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/fakes"
)

// Result is one repeat of one line, as it came. Nothing is averaged.
type Result struct {
	Line   string `json:"line"`
	Build  string `json:"build"`
	Repeat int    `json:"repeat"`
	// ProfileRun says this is the extra run that took the Collector's
	// profiles, whose numbers stay out of every table.
	ProfileRun bool `json:"profile_run,omitempty"`
	// Records is the records the load balancer accepted (answered 200).
	Records int64 `json:"records"`
	Summary
	CPUMicrosPerRecord   float64 `json:"cpu_us_per_record"`
	AllocatedKBPerRecord float64 `json:"allocated_kb_per_record"`
	OldestAge
	PeakResidentMB float64 `json:"peak_resident_mb"`
	PeakQueueMB    float64 `json:"peak_queue_mb"`
	// Lost is the records the load balancer accepted that never arrived.
	// It must be 0.
	Lost     int64        `json:"lost"`
	Delivery fakes.Report `json:"delivery"`
}

// SetCost sets the processor time and memory handed out per record, from
// the Collector's numbers before and after the repeat.
func (r *Result) SetCost(before, after Snapshot) {
	if r.Records == 0 {
		return
	}
	r.CPUMicrosPerRecord = (after.CPUSeconds - before.CPUSeconds) * 1e6 / float64(r.Records)
	r.AllocatedKBPerRecord = (after.AllocatedBytes - before.AllocatedBytes) / 1024 / float64(r.Records)
}

// Lost counts the records accepted that were not delivered.
func Lost(accepted, delivered *batch.RecordSet) int64 { return accepted.Missing(delivered) }

// Problems are the promises a repeat broke: lost records, a key on two
// owners, calls that failed outright. A full queue's 503 is not one: the
// client sends again.
func (r Result) Problems() []string {
	var problems []string
	if r.Lost > 0 {
		problems = append(problems, fmt.Sprintf("%s: %d records accepted but not delivered within 3 minutes of the end", r.which(), r.Lost))
	}
	if r.Delivery.OlderOwner > 0 {
		problems = append(problems, fmt.Sprintf("%s: %d records accepted by an older owner of their key", r.which(), r.Delivery.OlderOwner))
	}
	if r.Failed > 0 {
		problems = append(problems, fmt.Sprintf("%s: %d calls failed", r.which(), r.Failed))
	}
	return problems
}

// which names the run: its line and repeat, or its line's profile run of
// its build, as the profile runs of two builds have no repeat number.
func (r Result) which() string {
	if r.ProfileRun {
		return r.Line + " " + r.Build + " profile run"
	}
	return fmt.Sprintf("%s repeat %d", r.Line, r.Repeat)
}

// Save writes the result to folder/result.json.
func (r Result) Save(folder string) error {
	if err := os.MkdirAll(folder, 0o750); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(folder, "result.json"), raw, 0o600)
}

// NextRunFolder makes out/run-001, run-002 and so on: the first that does
// not exist yet, so a run never writes over an earlier one.
func NextRunFolder(out string) (string, error) {
	if err := os.MkdirAll(out, 0o750); err != nil {
		return "", err
	}
	for n := 1; n < 10000; n++ {
		folder := filepath.Join(out, fmt.Sprintf("run-%03d", n))
		err := os.Mkdir(folder, 0o750)
		if err == nil {
			return folder, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return "", err
		}
	}
	return "", fmt.Errorf("%s: run-001 to run-9999 all exist: %w", out, os.ErrExist)
}

// table writes aligned columns and keeps the first error.
type table struct {
	w   *tabwriter.Writer
	err error
}

func newTable(out io.Writer, flags uint) *table {
	return &table{w: tabwriter.NewWriter(out, 0, 0, 2, ' ', flags)}
}

func (t *table) row(format string, values ...any) {
	if t.err == nil {
		_, t.err = fmt.Fprintf(t.w, format, values...)
	}
}

func (t *table) flush() error {
	if t.err != nil {
		return t.err
	}
	return t.w.Flush()
}

// WriteTable prints one line per repeat.
func WriteTable(out io.Writer, results []Result) error {
	w := newTable(out, tabwriter.AlignRight)
	w.row("%s\n", "line\tbuild\trepeat\tcalls\tp50 ms\tp95 ms\tp99 ms\trefused\tfailed\tnot sent\t"+
		"cpu us/record\tKB/record\tpeak MB\toldest age s\tage affected s\tage others s\tcatch up s\tqueue MB\tlost\ttwice\tolder owner\t")
	for _, r := range results {
		w.row("%s\t%s\t%d\t%d\t%.2f\t%.2f\t%.2f\t%d\t%d\t%d\t%.1f\t%.2f\t%.0f\t%.1f\t%.1f\t%.1f\t%.0f\t%.1f\t%d\t%d\t%d\t\n",
			r.Line, r.Build, r.Repeat, r.Calls, r.P50, r.P95, r.P99, r.Refused, r.Failed, r.NotSent,
			r.CPUMicrosPerRecord, r.AllocatedKBPerRecord, r.PeakResidentMB,
			r.MaxSeconds, r.MaxAffectedSeconds, r.MaxOthersSeconds, r.CatchUpSeconds, r.PeakQueueMB,
			r.Lost, r.Delivery.Twice, r.Delivery.OlderOwner)
	}
	return w.flush()
}

// WriteOverhead sets each steady logs repeat beside the direct repeat of
// the same rate, build and number: the extra answer time the load balancer adds.
func WriteOverhead(out io.Writer, results []Result) error {
	w := newTable(out, tabwriter.AlignRight)
	w.row("line\trepeat\textra p50 ms\textra p95 ms\textra p99 ms\t\n")
	for _, r := range results {
		name, isSteady := strings.CutPrefix(r.Line, "steady-logs-")
		if !isSteady {
			continue
		}
		at := slices.IndexFunc(results, func(d Result) bool {
			return d.Line == "direct-logs-"+name && d.Repeat == r.Repeat && d.Build == r.Build
		})
		if at < 0 {
			continue
		}
		d := results[at]
		w.row("%s\t%d\t%.2f\t%.2f\t%.2f\t\n", r.Line, r.Repeat, r.P50-d.P50, r.P95-d.P95, r.P99-d.P99)
	}
	return w.flush()
}

// comparedNumber is a number a side-by-side run compares.
type comparedNumber struct {
	name string
	of   func(Result) float64
}

// comparedNumbers are the numbers a side-by-side run compares.
func comparedNumbers() []comparedNumber {
	return []comparedNumber{
		{"cpu us/record", func(r Result) float64 { return r.CPUMicrosPerRecord }},
		{"KB/record", func(r Result) float64 { return r.AllocatedKBPerRecord }},
		{"p95 ms", func(r Result) float64 { return r.P95 }},
		{"age affected s", func(r Result) float64 { return r.MaxAffectedSeconds }},
	}
}

// WriteCompare gives, per line and number, the checkout's range of change
// against the other build's middle repeat: from the checkout's best repeat
// to its worst. If even the worst is below, a fix is real, not noise.
func WriteCompare(out io.Writer, results []Result) error {
	w := newTable(out, 0)
	w.row("line\tnumber\tcheckout against base\t\n")
	var lines []string
	for _, r := range results {
		if !slices.Contains(lines, r.Line) {
			lines = append(lines, r.Line)
		}
	}
	for _, line := range lines {
		for _, number := range comparedNumbers() {
			var base, checkout []float64
			for _, r := range results {
				switch {
				case r.Line != line:
				case r.Build == Base:
					base = append(base, number.of(r))
				case r.Build == Checkout:
					checkout = append(checkout, number.of(r))
				}
			}
			middle := middleOf(base)
			if middle == 0 || len(checkout) == 0 {
				continue
			}
			w.row("%s\t%s\t%+.0f%% to %+.0f%%\t\n", line, number.name,
				(slices.Min(checkout)/middle-1)*100, (slices.Max(checkout)/middle-1)*100)
		}
	}
	return w.flush()
}

// middleOf is the middle value, or the higher of the two middle ones.
func middleOf(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Sorted(slices.Values(values))
	return sorted[len(sorted)/2]
}
