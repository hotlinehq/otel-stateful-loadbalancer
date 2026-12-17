#!/usr/bin/env bash
# release-modules.sh versions|tag vX.Y.Z: the Go modules' part of a release
# (release question Q1, Peter, 2026-12-17; docs/releasing.md). It finds the
# modules itself, so a new one cannot be left out of a release.
#
#   versions  makes every module here require the others at the version,
#             so that once each is tagged, someone outside can `go get`
#             the exporter. Inside this checkout the replace lines still
#             point every module at its folder, so builds and tests here
#             never fetch a tag.
#   tag       tags the checked-out commit for every published module and
#             pushes the tags: the other modules' tags together, then the
#             core's tag on its own, because GitHub starts no workflow for
#             tags pushed more than three at a time, and the core's tag is
#             the one that starts the image workflow. Go finds a module in
#             a folder by a tag that starts with the folder's path.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
command=${1:-}
version=${2:-}
[[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || { echo "usage: release-modules.sh versions|tag vX.Y.Z" >&2; exit 1; }

# published lists the folder of every module others build with: all but
# the test tools under load/ and e2e/, the core (.) first.
published() {
  git ls-files '*go.mod' | grep -v -E '^(load|e2e)/' | xargs -n1 dirname | sort
}

case "$command" in
versions)
  # paths matches the import path of any published module, and no other.
  paths=$(published | sed -e 's#^\.$##' -e 's#^\(.\)#/\1#' | paste -sd '|' -)
  for mod in $(git ls-files '*go.mod'); do
    sed -i.bak -E "s#^(\tgithub\.com/hotlinehq/otel-stateful-loadbalancer($paths)) v[^ ]+( // indirect)?\$#\1 $version\3#" "$mod"
    rm "$mod.bak"
  done
  echo "every module now requires the others at $version"
  ;;
tag)
  tags=()
  for dir in $(published); do
    if [ "$dir" = . ]; then continue; fi
    git tag -a "$dir/$version" -m "$dir/$version"
    tags+=("$dir/$version")
  done
  git tag -a "$version" -m "$version"
  git push origin "${tags[@]}"
  git push origin "$version"
  ;;
*)
  echo "usage: release-modules.sh versions|tag vX.Y.Z" >&2
  exit 1
  ;;
esac
