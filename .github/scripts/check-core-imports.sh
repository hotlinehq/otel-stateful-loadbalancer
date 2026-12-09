#!/usr/bin/env bash
# check-core-imports.sh fails when the core module's code imports anything
# outside Go's standard library and the core itself. A stateful service
# imports the core, and must not get the Collector or Kubernetes with it
# (Peter, 2026-12-09, Q1). Tests may use Ginkgo and Gomega.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
core=github.com/hotlinehq/otel-stateful-loadbalancer
found=$(GOWORK=off go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' ./... |
  grep -v -E "^$core(/|\$)" || true)
if [ -n "$found" ]; then
  echo "the core module's code imports packages outside the standard library:"
  echo "$found"
  exit 1
fi
