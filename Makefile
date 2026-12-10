.SILENT:
include .github/scripts/collector.env

# Every Go module here. The core has the standard library only; each
# Collector component is a module of its own (docs/decisions/scaffold.md).
MODULES = . exporter/statefulloadbalancingexporter extension/ringguardextension store/storetest store/kube
# The store tests run in their own module, so the in-memory store they
# test is counted there (store decision 14).
CORE = github.com/hotlinehq/otel-stateful-loadbalancer
# The Kubernetes store's tests run a real Kubernetes API server, of the
# release contrib's Kubernetes client is built for (store decision 15).
SETUP_ENVTEST = sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.4-0.20261123171039-055e78270477
ENVTEST_KUBERNETES = 1.37.x
BUILDER = $(shell go env GOPATH)/bin/builder

.PHONY: test cover lint ocb-check contrib image upstream builder manifest-check tla-break tla-safety tla-check

# test runs every module's tests with the race detector, on every pull
# request (Peter, 2026-12-09, Q2), and gathers coverage in cover.out.
test:
	echo "mode: atomic" > cover.out
	export KUBEBUILDER_ASSETS=$$(go run $(SETUP_ENVTEST) use $(ENVTEST_KUBERNETES) -p path); \
	for m in $(MODULES); do \
		cover=""; \
		if [ $$m = store/storetest ]; then cover=-coverpkg=./...,$(CORE)/store; fi; \
		(cd $$m && go test -race -count=1 -covermode=atomic -coverprofile=cover.part $$cover ./...) || exit 1; \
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
# closedStart can take hours. tla-check runs one config, as the tla workflow
# does on its own machine for each: make tla-check CONFIG=break-blindWrite.cfg
tla-break: docs/tla/tla2tools.jar
	cd docs/tla && for c in vote.cfg break-*.cfg; do ./check.sh $$c || exit 1; done

# tla-safety runs the real algorithm's checks, every config that does not
# break a rule on purpose: about half an hour each on 4 cores.
tla-safety: docs/tla/tla2tools.jar
	cd docs/tla && for c in *.cfg; do \
		case $$c in vote.cfg | break-*) continue ;; esac; \
		./check.sh $$c || exit 1; \
	done

tla-check: docs/tla/tla2tools.jar
	docs/tla/check.sh $(CONFIG)

TLA_TOOLS_VERSION = 1.8.0
docs/tla/tla2tools.jar:
	curl -fsSL -o $@ https://github.com/tlaplus/tlaplus/releases/download/v$(TLA_TOOLS_VERSION)/tla2tools.jar
