#!/usr/bin/env bash
# check-collector-pins.sh fails when a module here names a Collector module
# at a version other than the pinned release, or has a go line above that
# release's, and checks the outside build check's list too. Then the exporter drops into anyone's build of that release
# without changing what the rest of their build gets (docs/decisions/scaffold.md).
set -euo pipefail
root=$(git rev-parse --show-toplevel)
cd "$root"
# shellcheck source=collector.env
. .github/scripts/collector.env
status=0
while IFS= read -r mod; do
  # A replace of a Collector module would build against another version
  # here than in anyone's build, which ignores replaces in dependencies.
  if replaced=$(grep -E '^[[:space:]]*(replace[[:space:]]+)?go\.opentelemetry\.io/collector[^ ]*( v[^ ]+)?[[:space:]]+=>' "$mod"); then
    echo "$mod: replaces a Collector module: $replaced"
    status=1
  fi
  go=$(awk '$1 == "go" { print $2; exit }' "$mod")
  if [ "$go" != "$COLLECTOR_GO" ]; then
    echo "$mod: go $go, want go $COLLECTOR_GO, as Collector v$COLLECTOR_VERSION"
    status=1
  fi
  while read -r path version; do
    case $version in
      "v$COLLECTOR_VERSION" | "v$COLLECTOR_STABLE_VERSION") ;;
      *) echo "$mod: $path $version, want v$COLLECTOR_VERSION or v$COLLECTOR_STABLE_VERSION"; status=1 ;;
    esac
  done < <(awk '$1 ~ /^go\.opentelemetry\.io\/collector/ { print $1, $2 } $1 == "require" && $2 ~ /^go\.opentelemetry\.io\/collector/ { print $2, $3 }' "$mod")
done < <(git ls-files '*go.mod')
# The outside build check and the load test's Collector name Collector
# modules too, as a user would.
for list in distro/ocb-check.yaml load/otelcol.yaml; do
  while read -r path version; do
    case $version in
      "v$COLLECTOR_VERSION" | "v$COLLECTOR_STABLE_VERSION") ;;
      *) echo "$list: $path $version, want v$COLLECTOR_VERSION or v$COLLECTOR_STABLE_VERSION"; status=1 ;;
    esac
  done < <(awk '$2 == "gomod:" && $3 ~ /^go\.opentelemetry\.io\/collector/ { print $3, $4 }' "$list")
done
work=$(awk '$1 == "go" { print $2; exit }' go.work)
if [ "$work" != "$COLLECTOR_GO" ]; then
  echo "go.work: go $work, want go $COLLECTOR_GO"
  status=1
fi
exit $status
