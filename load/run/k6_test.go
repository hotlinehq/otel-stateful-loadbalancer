package run_test

import (
	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("k6's summary of a repeat", func() {
	It("gives how long a client waits for an answer at p50, p95 and p99, and the calls made, refused and failed", func() {
		summary, err := run.ReadSummary([]byte(`{"metrics": {
			"http_req_duration": {"p(50)": 1.5, "p(95)": 4.25, "p(99)": 9, "max": 20, "count": 1000},
			"http_reqs": {"count": 1000, "rate": 50},
			"refused_calls": {"count": 7},
			"failed_calls": {"count": 2},
			"dropped_iterations": {"count": 3}
		}}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(summary).To(Equal(run.Summary{P50: 1.5, P95: 4.25, P99: 9, Calls: 1000, Refused: 7, Failed: 2, NotSent: 3}))
	})

	It("counts what k6 never saw as zero", func() {
		summary, err := run.ReadSummary([]byte(`{"metrics": {"http_reqs": {"count": 10}}}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(summary).To(Equal(run.Summary{Calls: 10}))
	})

	It("refuses a file that is not k6's summary", func() {
		_, err := run.ReadSummary([]byte("not json"))
		Expect(err).To(HaveOccurred())
	})

	It("gives k6 the line's settings, and sends to Grafana only when its address is set", func() {
		line := pick("steady-traces-200")
		env := run.K6Env(line, "http://127.0.0.1:8", "/work/accepted", "abc")
		Expect(env).To(ContainElements("SIGNAL=traces", "RATE=200", "DURATION=20s", "TARGET=http://127.0.0.1:8",
			"BATCH_SIZE=100", "KEYS=10000", "KEYS_PER_CALL=10", "K6_NO_USAGE_REPORT=true", "ACCEPTED_FILE=/work/accepted", "SERVICE=stateful-loadbalancer-load", "LINE=steady-traces-200"))
		Expect(run.K6Outputs(map[string]string{})).To(BeEmpty())
		Expect(run.K6Outputs(map[string]string{"K6_PROMETHEUS_RW_SERVER_URL": "https://prom.example"})).To(Equal([]string{"-o", "experimental-prometheus-rw"}))
	})
})
