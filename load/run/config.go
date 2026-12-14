package run

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strconv"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/batch"
)

// ServiceName names the Collector's own numbers in Grafana, so they are
// never mixed with Hotline's (Peter, 2026-12-12).
const ServiceName = "stateful-loadbalancer-load"

// Grafana is where the Collector's own numbers also go, when Endpoint is
// set: Grafana Cloud's OpenTelemetry address (ending in /otlp), the
// instance id and a token.
type Grafana struct{ Endpoint, Username, Password string }

// Setup is what one repeat's Collector needs to know besides its line.
type Setup struct {
	// Receivers are the receivers' URLs, for a static list.
	Receivers []string
	// Work is the repeat's own folder: the queue and the receivers file.
	Work string
	// IngestPort is where the Collector takes OTLP over HTTP from k6.
	IngestPort int
	// TelemetryURL is where the runner takes the Collector's own numbers.
	TelemetryURL string
	// ProfilePort is where the Collector serves Go's profile pages, only in
	// the extra run that takes profiles; 0 in a measured repeat, so
	// profiling never slows the numbers.
	ProfilePort int
	// Commit is the commit measured.
	Commit  string
	Grafana Grafana
}

// ReceiversFile is where the ring change line lists its receivers.
func (s Setup) ReceiversFile() string { return filepath.Join(s.Work, "receivers.yaml") }

// CollectorConfig is the Collector's config for one repeat of line, as
// JSON, which the Collector reads as YAML.
func CollectorConfig(line Line, setup Setup) []byte {
	queue := map[string]any{"storage": "file_storage"}
	if line.ShardSizeMiB > 0 {
		queue["shard_size_mib"] = line.ShardSizeMiB
	}
	receivers := map[string]any{"static": setup.Receivers}
	if line.Fault.Kind == AddReceiver {
		receivers = map[string]any{"file": map[string]any{"path": setup.ReceiversFile(), "interval": "1s"}}
	}
	pipeline := map[string]any{"receivers": []string{"otlp"}, "exporters": []string{"stateful_loadbalancing"}}
	extensions := map[string]any{"file_storage": map[string]any{"directory": filepath.Join(setup.Work, "queue")}}
	extensionNames := []string{"file_storage"}
	if setup.ProfilePort > 0 {
		extensions["pprof"] = map[string]any{"endpoint": "127.0.0.1:" + strconv.Itoa(setup.ProfilePort)}
		extensionNames = append(extensionNames, "pprof")
	}
	config := map[string]any{
		"extensions": extensions,
		"receivers": map[string]any{"otlp": map[string]any{"protocols": map[string]any{
			"http": map[string]any{"endpoint": "127.0.0.1:" + strconv.Itoa(setup.IngestPort)},
		}}},
		"exporters": map[string]any{"stateful_loadbalancing": map[string]any{
			"http":        map[string]any{},
			"receivers":   receivers,
			"store":       map[string]any{"in_memory": map[string]any{}},
			"routing_key": map[string]any{"default": []string{batch.KeyAttribute}, "traces": []string{"trace_id"}},
			"queue":       queue,
		}},
		"service": map[string]any{
			"extensions": extensionNames,
			"telemetry":  telemetry(line, setup),
			"pipelines":  map[string]any{"logs": pipeline, "traces": pipeline, "metrics": pipeline},
		},
	}
	out, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		panic(fmt.Sprintf("run: a config built here does not encode: %v", err)) // only maps, strings and numbers
	}
	return out
}

func telemetry(line Line, setup Setup) map[string]any {
	readers := []any{reader(1000, setup.TelemetryURL, nil)}
	if setup.Grafana.Endpoint != "" {
		sign := base64.StdEncoding.EncodeToString([]byte(setup.Grafana.Username + ":" + setup.Grafana.Password))
		readers = append(readers, reader(10000, setup.Grafana.Endpoint+"/v1/metrics",
			[]any{map[string]any{"name": "Authorization", "value": "Basic " + sign}}))
	}
	var attributes []any
	for _, pair := range ResourceAttributes(line, setup.Commit) {
		attributes = append(attributes, map[string]any{"name": pair[0], "value": pair[1]})
	}
	return map[string]any{
		"resource": map[string]any{"attributes": attributes},
		"metrics":  map[string]any{"level": "detailed", "readers": readers},
	}
}

func reader(intervalMillis int, endpoint string, headers []any) map[string]any {
	otlp := map[string]any{"protocol": "http/protobuf", "endpoint": endpoint}
	if headers != nil {
		otlp["headers"] = headers
	}
	return map[string]any{"periodic": map[string]any{"interval": intervalMillis, "exporter": map[string]any{"otlp": otlp}}}
}

// ResourceAttributes name the service, the commit and the line, as names
// and values, in a fixed order. k6 tags its own numbers the same way.
func ResourceAttributes(line Line, commit string) [][2]string {
	return [][2]string{
		{"service.name", ServiceName},
		{"service.version", commit},
		{"service.instance.id", line.Name},
		{"load.line", line.Name},
		{"load.signal", string(line.Signal)},
		{"load.rate", strconv.Itoa(line.Rate)},
	}
}
