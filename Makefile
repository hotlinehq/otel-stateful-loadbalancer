.SILENT:
include .github/scripts/collector.env

# Every Go module here. The core has the standard library only; each
# Collector component is a module of its own (docs/decisions/scaffold.md).
MODULES = . exporter/statefulloadbalancingexporter extension/ringguardextension
BUILDER = $(shell go env GOPATH)/bin/builder

.PHONY: test cover lint ocb-check contrib image upstream builder manifest-check tla-break tla-safety

# test runs every module's tests with the race detector, on every pull
# request (Peter, 2026-12-09, Q2), and gathers coverage in cover.out.
test:
	echo "mode: atomic" > cover.out
	for m in $(MODULES); do \
		(cd $$m && go test -race -count=1 -covermode=atomic -coverprofile=cover.part ./...) || exit 1; \
		tail -n +2 $$m/cover.part >> cover.out; \
	done

# cover fails when any function is below 100% covered, and names the lines
# no test ran.
cover:
	test -f cover.out || { echo "cover.out not found, run 'make test' first"; exit 1; }
	go tool cover -func cover.out > cover.func.txt
	-grep -v "100.0" cover.func.txt
	! grep -q -v "100.0" cover.func.txt || { \
		echo "lines no test ran:"; \
		awk 'NR > 1 { hits[$$1] += $$3 } END { for (b in hits) if (hits[b] == 0) print "  " b }' cover.out | sort; \
		exit 1; }

# lint needs golangci-lint v2.15 built with Go 1.27:
#   GOTOOLCHAIN=go1.27.4 go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
lint:
	bash .github/scripts/check-test-waits.sh
	bash .github/scripts/check-goroutines.sh
	bash .github/scripts/check-core-imports.sh
	bash .github/scripts/check-collector-pins.sh
	go run github.com/fe3dback/go-arch-lint@v1.19.3 check --project-path .
	for m in $(MODULES); do (cd $$m && go vet ./... && golangci-lint run ./...) || exit 1; done

builder:
	go install go.opentelemetry.io/collector/cmd/builder@v$(COLLECTOR_VERSION)

# ocb-check builds the smallest outside Collector with the builder, as
# someone else would, without this repository's go.work, and checks that
# the exporter and the ring guard extension are in it.
ocb-check: builder
	mkdir -p distro/_build
	cd distro && GOWORK=off $(BUILDER) --config ocb-check.yaml
	distro/_build/ocb-check/otelcol-ocb-check components > distro/_build/ocb-check/components.txt
	grep -q 'name: stateful_loadbalancing' distro/_build/ocb-check/components.txt
	grep -q 'name: ring_guard' distro/_build/ocb-check/components.txt
	echo "the outside build has the stateful_loadbalancing exporter and the ring_guard extension"

# upstream checks out contrib's releases repository at the pinned tag in
# _upstream and prepares the OBI source folder that contrib's list needs.
upstream:
	test -d _upstream || git clone --quiet --depth 1 --branch v$(COLLECTOR_VERSION) \
		https://github.com/open-telemetry/opentelemetry-collector-releases _upstream
	test -d _upstream/internal/obi-src || (cd _upstream && bash scripts/prepare-obi.sh otelcol-contrib)

# contrib builds our image's Collector for GOARCH (default: this machine)
# into dist/linux_<arch>.
contrib: builder upstream
	mkdir -p distro/_build dist/linux_$$(go env GOARCH)
	cd distro && GOWORK=off CGO_ENABLED=0 GOOS=linux $(BUILDER) --config manifest.yaml
	cp distro/_build/contrib/otelcol-contrib-stateful-loadbalancer dist/linux_$$(go env GOARCH)/

# image builds the image from the programs in dist/linux_amd64 and
# dist/linux_arm64 (GOARCH=amd64 make contrib, GOARCH=arm64 make contrib).
# The image compiles nothing itself.
image:
	docker buildx build -f distro/Dockerfile --platform linux/amd64,linux/arm64 -t otelcol-contrib-stateful-loadbalancer .

# manifest-check fails when distro/manifest.yaml is not what the script makes.
manifest-check:
	bash .github/scripts/update-collector.sh
	git diff --exit-code distro/manifest.yaml distro/config.yaml

# tla-break runs the model checks that break one rule on purpose; each must
# find two writers (docs/tla/README.md). Most take seconds; blindWrite and
# closedStart can take hours. The model checker's progress shows as it runs,
# and is kept in docs/tla/<config>.log to look for two writers afterwards.
tla-break: docs/tla/tla2tools.jar
	cd docs/tla && for c in vote.cfg break-*.cfg; do \
		echo "$$c: checking"; \
		flags=-deadlock; [ $$c = vote.cfg ] && flags=; \
		java -cp tla2tools.jar tlc2.TLC $$flags -noGenerateSpecTE -workers auto -config $$c RingSwitch.tla 2>&1 | tee $$c.log; \
		grep -q 'Invariant OneWriter is violated' $$c.log || { echo "$$c: did not find two writers"; exit 1; }; \
		echo "$$c: finds two writers, as it must"; \
	done

# tla-safety runs the real algorithm's checks: about half an hour each on 4 cores.
tla-safety: docs/tla/tla2tools.jar
	cd docs/tla && java -cp tla2tools.jar tlc2.TLC -deadlock -workers auto -config fence-safety.cfg RingSwitch.tla
	cd docs/tla && java -cp tla2tools.jar tlc2.TLC -deadlock -workers auto -config cas-safety.cfg RingSwitch.tla
	cd docs/tla && java -cp tla2tools.jar tlc2.TLC -deadlock -lncheck final -workers auto -config fence-live.cfg RingSwitch.tla

TLA_TOOLS_VERSION = 1.8.0
docs/tla/tla2tools.jar:
	curl -fsSL -o $@ https://github.com/tlaplus/tlaplus/releases/download/v$(TLA_TOOLS_VERSION)/tla2tools.jar
