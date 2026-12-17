#!/usr/bin/env bash
# update-collector.sh writes the versions in distro/manifest.yaml, the
# Collector builder's list for our image. The list of components is kept by
# hand; each contrib component's version is the one contrib's own list
# gives it at the pinned release, from
# open-telemetry/opentelemetry-collector-releases. CI runs this script and
# fails when a version differs (docs/decisions/scaffold.md, decision 5).
#
#   usage: .github/scripts/update-collector.sh            write the versions again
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

# Every component of ours not from this repository takes the version
# contrib's own list gives it at the pinned release, so the image builds
# what contrib tested together. Most are the release's number; a few, such
# as k8sattributesprocessor, have their own. A component contrib's list
# does not hold stops the script.
versions=$(echo "$contrib" | awk '$1 == "-" && $2 == "gomod:" { print $3, $4 }')
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
awk -v release="$COLLECTOR_VERSION" -v versions="$versions" '
  BEGIN {
    n = split(versions, lines, "\n")
    for (i = 1; i <= n; i++) { split(lines[i], f, " "); version[f[1]] = f[2] }
  }
  /^  version:/ { print "  version: " release; next }
  $1 == "-" && $2 == "gomod:" && $3 !~ /^github\.com\/hotlinehq\// {
    if (!($3 in version)) { print "not in contrib'"'"'s list at v" release ": " $3 > "/dev/stderr"; failed = 1 }
    else { sub(/ v[^ ]+$/, " " version[$3]) }
  }
  { print }
  END { exit failed }
' distro/manifest.yaml > "$tmp"
mv "$tmp" distro/manifest.yaml
echo "distro/manifest.yaml: contrib's versions at v$COLLECTOR_VERSION"
