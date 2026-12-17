#!/usr/bin/env bash
# update-collector.sh writes distro/manifest.yaml, the Collector builder's
# list for our image, and distro/config.yaml, the image's default config.
# The list is contrib's own list at the pinned release, from
# open-telemetry/opentelemetry-collector-releases, with our components
# added. Neither file is edited by hand; CI runs this script and
# fails when either differs (docs/decisions/scaffold.md).
#
#   usage: .github/scripts/update-collector.sh            write the manifest again
#          .github/scripts/update-collector.sh 0.167.0 1.73.0
#                                                 move to another release:
#                                                 collector.env, the
#                                                 manifest, ocb-check.yaml,
#                                                 load/otelcol.yaml
#                                                 and every go.mod
set -euo pipefail
root=$(git rev-parse --show-toplevel)
cd "$root"
# shellcheck source=collector.env
. .github/scripts/collector.env

if [ $# -eq 2 ]; then
  COLLECTOR_VERSION=$1 COLLECTOR_STABLE_VERSION=$2
  release_go=$(curl -fsSL "https://raw.githubusercontent.com/open-telemetry/opentelemetry-collector/v$COLLECTOR_VERSION/go.mod" |
    awk '$1 == "go" { print $2; exit }')
  # The go line never drops below what a library here already needs, and
  # rises when the new release needs more.
  GO_LINE=$(printf '%s\n%s\n' "$GO_LINE" "$release_go" | sort -V | tail -1)
  sed -i.bak -e "s/^COLLECTOR_VERSION=.*/COLLECTOR_VERSION=$COLLECTOR_VERSION/" \
    -e "s/^COLLECTOR_STABLE_VERSION=.*/COLLECTOR_STABLE_VERSION=$COLLECTOR_STABLE_VERSION/" \
    -e "s/^GO_LINE=.*/GO_LINE=$GO_LINE/" .github/scripts/collector.env
  rm .github/scripts/collector.env.bak
  sed -i.bak -E -e "s#(go\.opentelemetry\.io/collector/[^ ]+) v0\.[0-9]+\.[0-9]+#\1 v$COLLECTOR_VERSION#" \
    -e "s#(go\.opentelemetry\.io/collector/[^ ]+) v1\.[0-9]+\.[0-9]+#\1 v$COLLECTOR_STABLE_VERSION#" distro/ocb-check.yaml
  rm distro/ocb-check.yaml.bak
  # The load test's Collector names contrib's file storage and pprof too, released
  # with the same number as the Collector's unstable modules.
  sed -i.bak -E -e "s#(go\.opentelemetry\.io/collector/[^ ]+) v0\.[0-9]+\.[0-9]+#\1 v$COLLECTOR_VERSION#" \
    -e "s#(go\.opentelemetry\.io/collector/[^ ]+) v1\.[0-9]+\.[0-9]+#\1 v$COLLECTOR_STABLE_VERSION#" \
    -e "s#(github\.com/open-telemetry/opentelemetry-collector-contrib/[^ ]+) v0\.[0-9]+\.[0-9]+#\1 v$COLLECTOR_VERSION#" load/otelcol.yaml
  rm load/otelcol.yaml.bak
  while IFS= read -r mod; do
    dir=$(dirname "$mod")
    # The load test's modules are outside go.work (Makefile, load-build).
    case $dir in load | load/*) export GOWORK=off ;; *) unset GOWORK ;; esac
    (cd "$dir" &&
      go mod edit -go="$GO_LINE" &&
      for dep in $(go list -m -f '{{if not .Main}}{{.Path}}{{end}}' all | grep '^go.opentelemetry.io/collector' || true); do
        case $(go list -m -f '{{.Version}}' "$dep") in
          v1.*) go get "$dep@v$COLLECTOR_STABLE_VERSION" ;;
          *) go get "$dep@v$COLLECTOR_VERSION" ;;
        esac
      done &&
      go mod tidy)
  done < <(git ls-files '*go.mod')
  go work edit -go="$GO_LINE"
fi

upstream="https://raw.githubusercontent.com/open-telemetry/opentelemetry-collector-releases/v$COLLECTOR_VERSION/distributions/otelcol-contrib/manifest.yaml"
contrib=$(curl -fsSL "$upstream")

# awk rewrites three places of contrib's list:
# - dist: our name and module, and the output folder distro/_build/contrib;
# - exporters: our exporter, taken from this checkout;
# - replaces: contrib's OBI component is built from a source folder that
#   its own .github/scripts/prepare-obi.sh makes. The image build checks out the
#   releases repository at the same tag in _upstream/ and runs that script
#   there, so the path points at it.
{
  echo "# Made by .github/scripts/update-collector.sh from contrib's list at v$COLLECTOR_VERSION:"
  echo "# $upstream"
  echo "# Do not edit by hand."
  echo "$contrib" | awk '
    /^dist:/ { in_dist = 1; print; next }
    in_dist && /^  module:/ { print "  module: github.com/hotlinehq/otel-stateful-loadbalancer/distro/contrib"; next }
    in_dist && /^  name:/ { print "  name: otelcol-contrib-stateful-loadbalancer"; next }
    in_dist && /^  description:/ { print "  description: OpenTelemetry Collector Contrib with the stateful load balancer"; next }
    in_dist && /^  output_path:/ { print "  output_path: ./_build/contrib"; next }
    /^[a-z]/ { in_dist = 0 }
    /^extensions:/ {
      print
      print "  # This repository, from this checkout."
      print "  - gomod: github.com/hotlinehq/otel-stateful-loadbalancer/extension/ringguardextension v0.0.0"
      print "    path: ../extension/ringguardextension"
      next
    }
    /^replaces:/ {
      print
      print "  # The core module, from this checkout until it is tagged."
      print "  - github.com/hotlinehq/otel-stateful-loadbalancer => ../../../"
      print "  # The Kubernetes, S3 and folder stores and their test module, the same."
      print "  - github.com/hotlinehq/otel-stateful-loadbalancer/store/kube => ../../../store/kube"
      print "  - github.com/hotlinehq/otel-stateful-loadbalancer/store/folder => ../../../store/folder"
      print "  - github.com/hotlinehq/otel-stateful-loadbalancer/store/s3 => ../../../store/s3"
      print "  - github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest => ../../../store/storetest"
      next
    }
    /^exporters:/ {
      print
      print "  # This repository, from this checkout."
      print "  - gomod: github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter v0.0.0"
      print "    path: ../exporter/statefulloadbalancingexporter"
      next
    }
    /^  - go\.opentelemetry\.io\/obi => / { print "  - go.opentelemetry.io/obi => ../../../_upstream/internal/obi-src"; next }
    { print }
  '
} > distro/manifest.yaml

# The image starts with contrib's own default config, so it behaves as
# stock contrib until someone configures the new exporter.
{
  echo "# contrib's default config at v$COLLECTOR_VERSION, copied by .github/scripts/update-collector.sh."
  echo "# Do not edit by hand."
  curl -fsSL "https://raw.githubusercontent.com/open-telemetry/opentelemetry-collector-releases/v$COLLECTOR_VERSION/distributions/otelcol-contrib/config.yaml"
} > distro/config.yaml

for want in 'name: otelcol-contrib-stateful-loadbalancer' 'statefulloadbalancingexporter v0.0.0' 'ringguardextension v0.0.0' 'otel-stateful-loadbalancer => ../../../' '_upstream/internal/obi-src'; do
  grep -q "$want" distro/manifest.yaml || { echo "contrib's list changed shape: '$want' is missing from distro/manifest.yaml" >&2; exit 1; }
done
echo "distro/manifest.yaml: contrib v$COLLECTOR_VERSION and this repository's exporter and extension"
