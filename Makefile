.SILENT:
include .github/scripts/collector.env

# Every Go module here. The core has the standard library only; each
# Collector component is a module of its own (docs/decisions/scaffold.md).
MODULES = . exporter/statefulloadbalancingexporter extension/ringguardextension store/storetest store/kube store/s3 store/folder
# The store tests run in their own module, so the in-memory store they
# test is counted there (store decision 14); the fake Kubernetes API server
# in store/kube/kubetest is counted by the Kubernetes store's tests, and the
# fake S3 service in store/s3/s3test by the S3 store's.
CORE = github.com/hotlinehq/otel-stateful-loadbalancer
BUILDER = $(shell go env GOPATH)/bin/builder
# govulncheck, Go's own vulnerability scanner, pinned by version and
# built with our pinned Go, as it reads code that needs that Go.
GOVULNCHECK = GOTOOLCHAIN=go$(GO_LINE) go run golang.org/x/vuln/cmd/govulncheck@v1.11.0

.PHONY: test cover lint vulncheck vulncheck-collector ocb-check collector image builder manifest-check tla-break tla-safety tla-check tla-trace load load-build load-collector load-k6 load-runner load-test load-compare e2e

# test runs every module's tests with the race detector, on every pull
# request (Peter, 2026-12-09, Q2), and gathers coverage in cover.out.
test:
	echo "mode: atomic" > cover.out
	for m in $(MODULES); do \
		cover=""; \
		if [ $$m = store/storetest ]; then cover=-coverpkg=./...,$(CORE)/store; fi; \
		if [ $$m = store/kube ] || [ $$m = store/s3 ] || [ $$m = exporter/statefulloadbalancingexporter ]; then cover=-coverpkg=./...; fi; \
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
#   GOTOOLCHAIN=go1.27.5 go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
lint:
	bash .github/scripts/check-test-waits.sh
	bash .github/scripts/check-goroutines.sh
	bash .github/scripts/check-core-imports.sh
	bash .github/scripts/check-collector-pins.sh
	go run github.com/fe3dback/go-arch-lint@v1.19.3 check --project-path .
	for m in $(MODULES); do (cd $$m && go vet ./... && golangci-lint run ./...) || exit 1; done

# vulncheck checks every module's code against Go's list of known
# vulnerabilities, on every pull request (Peter, 2026-12-17). It fails when
# our code can reach a vulnerable function; a vulnerable library whose bad
# function is never called is only listed.
vulncheck:
	for m in $(MODULES); do (cd $$m && $(GOVULNCHECK) ./...) || exit 1; done

# vulncheck-collector checks the image's Collector for GOARCH, built by
# `make collector`, the same way. It reads the finished program, so it sees
# the libraries of every component in it, not only ours.
vulncheck-collector:
	$(GOVULNCHECK) -mode binary dist/linux_$$(go env GOARCH)/otelcol-stateful-loadbalancer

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

# collector builds our image's Collector for GOARCH (default: this machine)
# into dist/linux_<arch>.
# The program reports VERSION, our release's number, not the Collector's
# (release question Q2, Peter, 2026-12-17): the image workflow sets it from the git
# tag. The manifest stays as update-collector.sh made it; the build reads a
# copy with the version put in.
VERSION ?= 0.0.0-dev
collector: builder
	mkdir -p distro/_build dist/linux_$$(go env GOARCH)
	sed 's/^  version: .*/  version: $(VERSION)/' distro/manifest.yaml > distro/_build/manifest.yaml
	cd distro && GOWORK=off CGO_ENABLED=0 GOOS=linux $(BUILDER) --config _build/manifest.yaml
	cp distro/_build/collector/otelcol-stateful-loadbalancer dist/linux_$$(go env GOARCH)/

# image builds the image from the programs in dist/linux_amd64 and
# dist/linux_arm64 (GOARCH=amd64 make collector, GOARCH=arm64 make collector).
# The image compiles nothing itself.
image:
	docker buildx build -f distro/Dockerfile --platform linux/amd64,linux/arm64 -t otelcol-stateful-loadbalancer .

# manifest-check fails when the versions in distro/manifest.yaml are not
# contrib's own at the pinned release.
manifest-check:
	bash .github/scripts/update-collector.sh
	git diff --exit-code distro/manifest.yaml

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

# The TLA+ Community Modules, for the Json module that reads a trace.
COMMUNITY_MODULES_VERSION = 202612012002
docs/tla/CommunityModules-deps.jar:
	curl -fsSL -o $@ https://github.com/tlaplus/CommunityModules/releases/download/$(COMMUNITY_MODULES_VERSION)/CommunityModules-deps.jar

# tla-trace runs the real proposer, guards and store for seeds 1 to SEEDS
# (default 200), writes a trace of each run, and has the model checker
# follow each through RingSwitch.tla; then the same for the folder store's
# boundary chain through docs/tla/filestore/BoundaryChain.tla. It runs on
# every pull request
# (docs/tla/trace/README.md). More by hand: make tla-trace SEEDS=2000
tla-trace: docs/tla/tla2tools.jar docs/tla/CommunityModules-deps.jar
	docs/tla/trace/check.sh $(SEEDS)
	docs/tla/filestore/trace-check.sh $(SEEDS)

# The load test (load/README.md, docs/decisions/load-test.md). load-build
# builds what it runs: the Collector it measures (load/otelcol.yaml), k6
# with load/k6otlp added, and the runner. The load module and its k6
# extension are kept out of go.work and of MODULES: they are test tools,
# and k6's modules must never change the Collector's.
LOAD_K6_VERSION = v1.3.0
LOAD_XK6_VERSION = v1.5.1
LOAD_COMMIT ?= $(shell git rev-parse HEAD)

load-build: load-collector load-k6 load-runner

load-collector: builder
	mkdir -p load/out
	cd load && GOWORK=off $(BUILDER) --config otelcol.yaml

load-k6:
	mkdir -p load/out
	GOBIN=$(CURDIR)/load/out GOWORK=off go install go.k6.io/xk6/cmd/xk6@$(LOAD_XK6_VERSION)
	GOWORK=off load/out/xk6 build $(LOAD_K6_VERSION) \
		--with github.com/hotlinehq/otel-stateful-loadbalancer/load/k6otlp=./load/k6otlp \
		--replace github.com/hotlinehq/otel-stateful-loadbalancer/load=./load \
		--replace github.com/hotlinehq/otel-stateful-loadbalancer=. \
		--output load/out/k6

load-runner:
	cd load && GOWORK=off go build -o out/load ./cmd/load

# load-test runs the load tools' own tests. With the Collector and k6
# built (make load-build), it also runs one tiny line through them.
load-test:
	cd load && GOWORK=off go test -race -count=1 ./...
	cd load/k6otlp && GOWORK=off go vet ./...

# load runs every line, or only LINES (comma separated, see
# load/out/load -list), and writes load/results/run-NNN.
load: load-build
	load/out/load -commit $(LOAD_COMMIT) $(if $(LINES),-lines $(LINES))

# load-compare measures BASE_COLLECTOR (another build's
# load/out/otelcol/otelcol-load) and this checkout in turn, a repeat of
# each, so a change can be judged on the same computer in the same job.
load-compare: load-build
	test -n "$(BASE_COLLECTOR)" || { echo "BASE_COLLECTOR=<the other build's otelcol-load> is required"; exit 1; }
	load/out/load -commit $(LOAD_COMMIT) -base-collector $(BASE_COLLECTOR) -base-commit $(BASE_COMMIT) $(if $(LINES),-lines $(LINES))

# e2e runs the fault tests (e2e/README.md, docs/work-plan.md step 6): real
# sender processes, the Collector load-collector builds, sharing one ring
# in E2E_STORE (folder, kubernetes or s3; default folder). The e2e module
# is kept out of go.work and of MODULES, like the load module, so godog
# stays out of the Collector's modules (scaffold decision 10).
E2E_STORE ?= folder
e2e: load-collector
	cd e2e && GOWORK=off E2E_STORE=$(E2E_STORE) go test -race -count=1 -timeout 15m ./...
