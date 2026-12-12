package run

import (
	"encoding/json"
	"strconv"
)

// Summary is what k6 says about one repeat. The answer times are in
// milliseconds, from k6's http_req_duration: from sending a call until
// the whole answer is in.
type Summary struct {
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
	// Calls is the calls made.
	Calls int64 `json:"calls"`
	// Refused is the calls answered 503: a full shard queue.
	Refused int64 `json:"refused"`
	// Failed is the calls with any other answer than 200, or none.
	Failed int64 `json:"failed"`
	// NotSent is the calls k6 could not make on time: the limit of the
	// test computer, not of the load balancer.
	NotSent int64 `json:"not_sent"`
}

// ReadSummary reads the file k6 writes with --summary-export.
func ReadSummary(raw []byte) (Summary, error) {
	var file struct {
		Metrics map[string]map[string]float64 `json:"metrics"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		return Summary{}, err
	}
	m := file.Metrics
	return Summary{
		P50: m["http_req_duration"]["p(50)"], P95: m["http_req_duration"]["p(95)"], P99: m["http_req_duration"]["p(99)"],
		Calls:   int64(m["http_reqs"]["count"]),
		Refused: int64(m["refused_calls"]["count"]),
		Failed:  int64(m["failed_calls"]["count"]),
		NotSent: int64(m["dropped_iterations"]["count"]),
	}, nil
}

// K6Env is the environment of load/k6/load.js for one repeat of line. It
// is added to the runner's own, which carries the Grafana settings.
func K6Env(line Line, target, acceptedFile, commit string) []string {
	return []string{
		"SIGNAL=" + string(line.Signal),
		"RATE=" + strconv.Itoa(line.Rate),
		"DURATION=" + line.Duration.String(),
		"TARGET=" + target,
		"BATCH_SIZE=" + strconv.Itoa(BatchSize),
		"KEYS=" + strconv.Itoa(KeyCount),
		"KEYS_PER_CALL=" + strconv.Itoa(line.KeysPerCall),
		// k6 would otherwise tell Grafana Labs that it ran.
		"K6_NO_USAGE_REPORT=true",
		"ACCEPTED_FILE=" + acceptedFile,
		"SERVICE=" + ServiceName,
		"LINE=" + line.Name,
		"COMMIT=" + commit,
	}
}

// K6Outputs sends k6's own numbers to Grafana by Prometheus remote write,
// only when its address is set, so a run without the secrets is unchanged.
func K6Outputs(env map[string]string) []string {
	if env["K6_PROMETHEUS_RW_SERVER_URL"] == "" {
		return nil
	}
	return []string{"-o", "experimental-prometheus-rw"}
}
