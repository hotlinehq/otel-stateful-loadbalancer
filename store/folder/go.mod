module github.com/hotlinehq/otel-stateful-loadbalancer/store/folder

go 1.27.5

replace (
	github.com/hotlinehq/otel-stateful-loadbalancer => ../..
	github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest => ../storetest
)

require (
	github.com/hotlinehq/otel-stateful-loadbalancer v0.0.0-00010101000000-000000000000
	github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest v0.0.0-00010101000000-000000000000
	github.com/onsi/ginkgo/v2 v2.37.0
	github.com/onsi/gomega v1.45.0
)

require (
	github.com/Masterminds/semver/v3 v3.5.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-task/slim-sprig/v3 v3.0.0 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/google/pprof v0.0.0-20261207092506-5fc685c84086 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/mod v0.43.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/tools v0.53.0 // indirect
)
