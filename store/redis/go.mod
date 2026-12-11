module github.com/hotlinehq/otel-stateful-loadbalancer/store/redis

go 1.26.0

replace (
	github.com/hotlinehq/otel-stateful-loadbalancer => ../..
	github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest => ../storetest
)

require (
	github.com/alicebob/miniredis/v2 v2.41.0
	github.com/hotlinehq/otel-stateful-loadbalancer v0.0.0-00010101000000-000000000000
	github.com/hotlinehq/otel-stateful-loadbalancer/store/storetest v0.0.0-00010101000000-000000000000
	github.com/onsi/ginkgo/v2 v2.35.0
	github.com/onsi/gomega v1.45.0
	github.com/redis/go-redis/v9 v9.24.1
)

require (
	github.com/Masterminds/semver/v3 v3.5.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-task/slim-sprig/v3 v3.0.0 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/google/pprof v0.0.0-20261207092506-5fc685c84086 // indirect
	github.com/yuin/gopher-lua v1.1.1 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/mod v0.43.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	golang.org/x/tools v0.53.0 // indirect
)
