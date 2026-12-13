// Command load runs the load test of the stateful load balancer: see
// load/README.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/load/run"
)

func main() { os.Exit(load()) }

// load runs the load test and gives the exit code: 0, 1 when a promise
// was broken, 2 when the run could not be made.
func load() int {
	collector := flag.String("collector", "load/out/otelcol/otelcol-load", "the built Collector to measure")
	commit := flag.String("commit", "", "the commit of -collector")
	base := flag.String("base-collector", "", "another build, measured in turn for a side-by-side run")
	baseCommit := flag.String("base-commit", "", "the commit of -base-collector")
	k6 := flag.String("k6", "load/out/k6", "k6 built with load/k6otlp")
	script := flag.String("script", "load/k6/load.js", "the k6 script")
	out := flag.String("out", "load/results", "where the run folders go")
	lines := flag.String("lines", "", "the lines to run, by name, comma separated; empty runs them all")
	short := flag.Duration("short", 0, "run each line for at most this long, for a quick check")
	list := flag.Bool("list", false, "print the lines' names and stop")
	keysPerCall := flag.Int("keys-per-call", 0, "routing keys in one call, for every line; 0 keeps each line's own")
	flag.Parse()

	if *list {
		for _, line := range run.Lines() {
			fmt.Println(line.Name)
		}
		return 0
	}
	var names []string
	if *lines != "" {
		names = strings.Split(*lines, ",")
	}
	picked, err := run.Pick(run.Lines(), names)
	if err != nil {
		return fail(err)
	}
	for i := range picked {
		if *keysPerCall > 0 {
			picked[i].KeysPerCall = *keysPerCall
		}
	}
	if *short > 0 {
		picked = run.Shortened(picked, *short)
	}
	builds := []run.Build{{Label: run.Checkout, Collector: *collector, Commit: *commit}}
	if *base != "" {
		builds = []run.Build{{Label: run.Base, Collector: *base, Commit: *baseCommit}, builds[0]}
	}
	env := map[string]string{}
	for _, name := range []string{"GRAFANA_OTLP_ENDPOINT", "GRAFANA_OTLP_USERNAME", "GRAFANA_OTLP_PASSWORD", "K6_PROMETHEUS_RW_SERVER_URL",
		"GRAFANA_PYROSCOPE_URL", "GRAFANA_PYROSCOPE_USERNAME", "GRAFANA_PYROSCOPE_PASSWORD"} {
		env[name] = os.Getenv(name)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	started := time.Now()
	folder, problems, err := run.Run(ctx, run.Options{
		Builds: builds, K6: *k6, Script: *script, Out: *out, Lines: picked, Env: env, Log: os.Stdout,
	})
	if folder != "" {
		fmt.Printf("\nresults in %s (%s)\n", folder, time.Since(started).Round(time.Second))
	}
	if err != nil {
		return fail(err)
	}
	if len(problems) > 0 {
		return 1
	}
	return 0
}

func fail(err error) int {
	fmt.Fprintln(os.Stderr, "load:", err)
	return 2
}
