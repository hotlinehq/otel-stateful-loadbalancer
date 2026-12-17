#!/usr/bin/env bash
# set-module-versions.sh VERSION makes every module here require the others
# at VERSION (such as v0.1.0), so that once each module is tagged at that
# version, someone outside can `go get` the exporter (release question Q1,
# Peter, 2026-12-17; docs/releasing.md). Inside this checkout the replace
# lines still point every module at its folder, so builds and tests here
# never fetch a tag.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
version=${1:?usage: set-module-versions.sh vX.Y.Z}
[[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || { echo "not a version: $version" >&2; exit 1; }
for mod in exporter/statefulloadbalancingexporter extension/ringguardextension store/folder store/kube store/s3 store/storetest load e2e; do
  [ -f "$mod/go.mod" ] || continue
  sed -i.bak -E "s#^(\t(github\.com/hotlinehq/otel-stateful-loadbalancer(/store/(folder|kube|s3|storetest))?)) v[^ ]+( // indirect)?\$#\1 $version\5#" "$mod/go.mod"
  rm "$mod/go.mod.bak"
done
echo "every module now requires the others at $version"
