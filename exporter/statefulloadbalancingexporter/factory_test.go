package statefulloadbalancingexporter_test

import (
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configcompression"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/exporter"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter's settings (docs/decisions/exporter.md, decisions 6 to 12):
// one component, a small set, with what matters stated rather than
// defaulted.
var _ = Describe("The exporter's settings", func() {
	var sut configSUT
	BeforeEach(func() { sut = forConfig() })

	It("is named stateful_loadbalancing in Collector config", func() {
		Expect(sut.TypeInConfig()).To(Equal("stateful_loadbalancing"))
	})

	It("has a default config that passes the Collector's checks", func() {
		Expect(componenttest.CheckConfigStruct(sut.Default())).To(Succeed())
	})

	It("names the header x-ring-version, waits 5 seconds and compresses with gzip by default, over either protocol", func() {
		Expect(sut.Default().VersionHeader).To(Equal("x-ring-version"))
		Expect(sut.Default().Timeout.Seconds()).To(Equal(5.0))
		Expect(sut.FromYAML(map[string]any{"http": map[string]any{}}).HTTP.Get().Compression).To(Equal(configcompression.TypeGzip))
		Expect(sut.OverGRPCFromYAML(map[string]any{}).GRPC.Get().Compression).To(Equal(configcompression.TypeGzip))
	})

	It("reads the YAML of the README", func() {
		config := sut.FromYAML(map[string]any{
			"http":        map[string]any{"tls": map[string]any{"insecure": true}},
			"receivers":   map[string]any{"static": []any{"http://a:4318", "http://b:4318"}},
			"store":       map[string]any{"in_memory": map[string]any{}},
			"routing_key": map[string]any{"default": []any{"service.instance.id", "domain", "route"}, "traces": []any{"trace_id"}},
			"queue":       map[string]any{"storage": "file_storage"},
		})
		Expect(config.Validate()).To(Succeed())
		Expect(config.Receivers.Static).To(Equal([]string{"http://a:4318", "http://b:4318"}))
		Expect(config.RoutingKey.Default).To(Equal([]string{"service.instance.id", "domain", "route"}))
		Expect(config.RoutingKey.Traces).To(Equal([]string{"trace_id"}))
		Expect(config.RoutingKey.Metrics).To(BeNil())
	})

	It("accepts a config with every required setting", func() {
		Expect(sut.Valid().Validate()).To(Succeed())
	})

	It("needs the protocol stated: an http or a grpc block, exactly one (Q1, Peter, 2026-12-14)", func() {
		Expect(sut.Default().Validate()).To(MatchError(statefulloadbalancingexporter.ErrProtocol))
		Expect(sut.OverGRPCFromYAML(map[string]any{}).Validate()).To(Succeed())
		Expect(sut.OverGRPCFromYAML(nil).Validate()).To(Succeed(), "grpc: with nothing under it takes the defaults")
		Expect(sut.FromYAML(map[string]any{"grpc": map[string]any{}}).Validate()).To(MatchError(statefulloadbalancingexporter.ErrProtocol))
	})

	It("refuses the old protocol, tls and compression keys, which now live in the http or grpc block", func() {
		for _, key := range []string{"protocol", "tls", "compression"} {
			Expect(sut.ReadYAML(map[string]any{key: "http"})).NotTo(Succeed(), key)
		}
	})

	It("reads the Collector's client settings for each protocol: auth, headers, tls, compression and the rest", func() {
		block := map[string]any{
			"auth":        map[string]any{"authenticator": "bearertokenauth"},
			"headers":     map[string]any{"x-tenant": "blue"},
			"tls":         map[string]any{"ca_file": "ca.pem"},
			"compression": "zstd",
		}
		overHTTP := sut.FromYAML(map[string]any{"http": block})
		Expect(overHTTP.Validate()).To(Succeed())
		Expect(overHTTP.HTTP.Get().Auth.Get().AuthenticatorID).To(Equal(component.MustNewID("bearertokenauth")))
		Expect(overHTTP.HTTP.Get().Headers).To(Equal(configopaque.MapList{{Name: "x-tenant", Value: "blue"}}))
		Expect(overHTTP.HTTP.Get().TLS.CAFile).To(Equal("ca.pem"))
		Expect(overHTTP.HTTP.Get().Compression).To(Equal(configcompression.TypeZstd))
		Expect(overHTTP.HTTP.Get().ForceAttemptHTTP2).To(BeTrue(), "the Collector's defaults stay under what the YAML sets")
		overGRPC := sut.OverGRPCFromYAML(block)
		Expect(overGRPC.Validate()).To(Succeed())
		Expect(overGRPC.GRPC.Get().Auth.Get().AuthenticatorID).To(Equal(component.MustNewID("bearertokenauth")))
		Expect(overGRPC.GRPC.Get().Headers).To(Equal(configopaque.MapList{{Name: "x-tenant", Value: "blue"}}))
		Expect(overGRPC.GRPC.Get().BalancerName).To(Equal("round_robin"), "the Collector's defaults stay under what the YAML sets")
	})

	It("refuses an endpoint in either block: the receivers list decides each call's address (Q2, Peter, 2026-12-14)", func() {
		Expect(sut.FromYAML(map[string]any{"http": map[string]any{"endpoint": "http://a:4318"}}).Validate()).
			To(MatchError(statefulloadbalancingexporter.ErrEndpoint))
		Expect(sut.OverGRPCFromYAML(map[string]any{"endpoint": "a:4317"}).Validate()).
			To(MatchError(statefulloadbalancingexporter.ErrEndpoint))
	})

	It("refuses the other settings that name where calls go: a fixed Host header, in any case, and grpc's authority (code review)", func() {
		for _, name := range []string{"Host", "host"} {
			headers := map[string]any{"headers": map[string]any{name: "r0.example"}}
			Expect(sut.FromYAML(map[string]any{"http": headers}).Validate()).To(MatchError(statefulloadbalancingexporter.ErrEndpoint), name)
			Expect(sut.OverGRPCFromYAML(headers).Validate()).To(MatchError(statefulloadbalancingexporter.ErrEndpoint), name)
		}
		Expect(sut.OverGRPCFromYAML(map[string]any{"authority": "r0.example"}).Validate()).
			To(MatchError(statefulloadbalancingexporter.ErrEndpoint))
	})

	It("refuses a timeout in the http block: the timeout at the top holds for both protocols (Q5, Peter, 2026-12-14)", func() {
		Expect(sut.FromYAML(map[string]any{"http": map[string]any{"timeout": "1s"}}).Validate()).
			To(MatchError(statefulloadbalancingexporter.ErrHTTPTimeout))
	})

	It("refuses a fixed header named as one of the ring's own headers, in any case, over either protocol (Q3, Peter, 2026-12-14)", func() {
		for _, name := range []string{"x-ring-version", "X-Ring-Start", "x-RING-call"} {
			headers := map[string]any{"headers": map[string]any{"x-tenant": "blue", name: "7"}}
			Expect(sut.FromYAML(map[string]any{"http": headers}).Validate()).To(MatchError(statefulloadbalancingexporter.ErrFixedHeader), name)
			Expect(sut.OverGRPCFromYAML(headers).Validate()).To(MatchError(statefulloadbalancingexporter.ErrFixedHeader), name)
		}
		renamed := sut.FromYAML(map[string]any{"version_header": "x-v", "http": map[string]any{"headers": map[string]any{"x-v": "7"}}})
		Expect(renamed.Validate()).To(MatchError(statefulloadbalancingexporter.ErrFixedHeader))
	})

	It("needs the receivers' addresses", func() {
		config := sut.Valid()
		config.Receivers.Static = nil
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoReceivers))
	})

	It("takes the receivers from a list or from Kubernetes, not both", func() {
		config := sut.FromYAML(map[string]any{
			"routing_key": map[string]any{"default": []any{"route"}},
			"receivers":   map[string]any{"kubernetes": map[string]any{"service": "latency", "port": 4318}},
		})
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoReceivers))
		config.Receivers.Static = nil
		Expect(config.Validate()).To(Succeed())
	})

	It("needs a service and a port for Kubernetes receivers, reached by ip or dns", func() {
		config := sut.Valid()
		config.Receivers.Static = nil
		config.Receivers.Kubernetes = &statefulloadbalancingexporter.KubernetesReceiversConfig{Service: "latency", Port: 4318}
		for _, address := range []string{"", "ip", "dns"} {
			config.Receivers.Kubernetes.Address = address
			Expect(config.Validate()).To(Succeed(), address)
		}
		config.Receivers.Kubernetes.Address = "hostname"
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrKubernetesReceivers))
		config.Receivers.Kubernetes = &statefulloadbalancingexporter.KubernetesReceiversConfig{Port: 4318}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrKubernetesReceivers))
		config.Receivers.Kubernetes = &statefulloadbalancingexporter.KubernetesReceiversConfig{Service: "latency"}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrKubernetesReceivers))
	})

	It("takes the receivers from DNS, alone", func() {
		config := sut.FromYAML(map[string]any{
			"routing_key": map[string]any{"default": []any{"route"}},
			"receivers":   map[string]any{"dns": map[string]any{"hostname": "receivers.example", "port": 4318}},
		})
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoReceivers))
		config.Receivers.Static = nil
		Expect(config.Validate()).To(Succeed())
		config.Receivers.Kubernetes = &statefulloadbalancingexporter.KubernetesReceiversConfig{Service: "latency", Port: 4318}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoReceivers))
	})

	It("looks up DNS receivers every 5 seconds, and gives up a lookup after 1 second, by default", func() {
		config := sut.FromYAML(map[string]any{
			"routing_key": map[string]any{"default": []any{"route"}},
			"receivers":   map[string]any{"dns": map[string]any{"hostname": "receivers.example", "port": 4318}},
		})
		Expect(config.Receivers.DNS.Interval).To(Equal(5 * time.Second))
		Expect(config.Receivers.DNS.Timeout).To(Equal(time.Second))
	})

	It("needs a hostname and a port for DNS receivers, and an interval and a timeout above zero", func() {
		config := sut.Valid()
		config.Receivers.Static = nil
		valid := func() *statefulloadbalancingexporter.DNSReceiversConfig {
			return &statefulloadbalancingexporter.DNSReceiversConfig{Hostname: "receivers.example", Port: 4318, Interval: time.Second, Timeout: time.Second}
		}
		config.Receivers.DNS = valid()
		Expect(config.Validate()).To(Succeed())
		for _, broken := range []func(*statefulloadbalancingexporter.DNSReceiversConfig){
			func(d *statefulloadbalancingexporter.DNSReceiversConfig) { d.Hostname = "" },
			func(d *statefulloadbalancingexporter.DNSReceiversConfig) { d.Port = 0 },
			func(d *statefulloadbalancingexporter.DNSReceiversConfig) { d.Interval = 0 },
			func(d *statefulloadbalancingexporter.DNSReceiversConfig) { d.Timeout = 0 },
		} {
			config.Receivers.DNS = valid()
			broken(config.Receivers.DNS)
			Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrDNSReceivers))
		}
	})

	It("takes the receivers from a file or from DNS SRV records, each alone", func() {
		for _, receivers := range []map[string]any{
			{"file": map[string]any{"path": "/etc/receivers.yaml"}},
			{"dns_srv": map[string]any{"name": "_otlp._tcp.receivers.example"}},
		} {
			config := sut.FromYAML(map[string]any{"routing_key": map[string]any{"default": []any{"route"}}, "receivers": receivers})
			Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoReceivers))
			config.Receivers.Static = nil
			Expect(config.Validate()).To(Succeed())
		}
	})

	It("reads a receivers file every 5 seconds, and looks up DNS SRV records every 5 seconds giving up after 1 second, by default", func() {
		config := sut.FromYAML(map[string]any{
			"routing_key": map[string]any{"default": []any{"route"}},
			"receivers": map[string]any{
				"file":    map[string]any{"path": "/etc/receivers.yaml"},
				"dns_srv": map[string]any{"name": "_otlp._tcp.receivers.example"},
			},
		})
		Expect(config.Receivers.File.Interval).To(Equal(5 * time.Second))
		Expect(config.Receivers.DNSSRV.Interval).To(Equal(5 * time.Second))
		Expect(config.Receivers.DNSSRV.Timeout).To(Equal(time.Second))
	})

	It("needs a path and an interval above zero for file receivers", func() {
		config := sut.Valid()
		config.Receivers.Static = nil
		config.Receivers.File = &statefulloadbalancingexporter.FileReceiversConfig{Path: "/etc/receivers.yaml", Interval: time.Second}
		Expect(config.Validate()).To(Succeed())
		config.Receivers.File.Path = ""
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrFileReceivers))
		config.Receivers.File = &statefulloadbalancingexporter.FileReceiversConfig{Path: "/etc/receivers.yaml"}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrFileReceivers))
	})

	It("needs a name, and an interval and a timeout above zero, for DNS SRV receivers", func() {
		config := sut.Valid()
		config.Receivers.Static = nil
		valid := func() *statefulloadbalancingexporter.DNSSRVReceiversConfig {
			return &statefulloadbalancingexporter.DNSSRVReceiversConfig{Name: "_otlp._tcp.receivers.example", Interval: time.Second, Timeout: time.Second}
		}
		config.Receivers.DNSSRV = valid()
		Expect(config.Validate()).To(Succeed())
		for _, broken := range []func(*statefulloadbalancingexporter.DNSSRVReceiversConfig){
			func(d *statefulloadbalancingexporter.DNSSRVReceiversConfig) { d.Name = "" },
			func(d *statefulloadbalancingexporter.DNSSRVReceiversConfig) { d.Interval = 0 },
			func(d *statefulloadbalancingexporter.DNSSRVReceiversConfig) { d.Timeout = 0 },
		} {
			config.Receivers.DNSSRV = valid()
			broken(config.Receivers.DNSSRV)
			Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrDNSSRVReceivers))
		}
	})

	It("needs to know where the ring is kept: in memory, in Kubernetes, in S3 or in a folder, only one", func() {
		config := sut.Valid()
		config.Store.InMemory = nil
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoStore))
		config.Store.Kubernetes = &statefulloadbalancingexporter.KubernetesStoreConfig{}
		Expect(config.Validate()).To(Succeed())
		config.Store.InMemory = &statefulloadbalancingexporter.InMemoryConfig{}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoStore))
		config.Store.InMemory, config.Store.Kubernetes = nil, nil
		config.Store.S3 = &statefulloadbalancingexporter.S3StoreConfig{Bucket: "ring-store", Region: "eu-central-1", FilePath: "rings/latency.json"}
		Expect(config.Validate()).To(Succeed())
		config.Store.Kubernetes = &statefulloadbalancingexporter.KubernetesStoreConfig{}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoStore))
		config.Store.S3, config.Store.Kubernetes = nil, nil
		config.Store.Folder = &statefulloadbalancingexporter.FolderStoreConfig{Path: GinkgoT().TempDir()}
		Expect(config.Validate()).To(Succeed())
		config.Store.S3 = &statefulloadbalancingexporter.S3StoreConfig{Bucket: "ring-store", Region: "eu-central-1", FilePath: "rings/latency.json"}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoStore))
	})

	It("needs the path of a folder that exists, so a typo fails at start and not at the first write", func() {
		config := sut.Valid()
		config.Store.InMemory = nil
		config.Store.Folder = &statefulloadbalancingexporter.FolderStoreConfig{}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrFolderStore))
		// The folder store says what it takes, so its own words reach the user.
		config.Store.Folder = &statefulloadbalancingexporter.FolderStoreConfig{Path: "rings/team-a"}
		Expect(config.Validate()).To(MatchError(folder.ErrPath))
		config.Store.Folder = &statefulloadbalancingexporter.FolderStoreConfig{Path: GinkgoT().TempDir() + "/missing"}
		Expect(config.Validate()).To(MatchError(folder.ErrPath))
	})

	It("needs the bucket, its region and a file path, so deployments sharing a bucket keep their own rings", func() {
		config := sut.Valid()
		config.Store.InMemory = nil
		for _, broken := range []statefulloadbalancingexporter.S3StoreConfig{
			{Region: "eu-central-1", FilePath: "rings/latency.json"},
			{Bucket: "ring-store", FilePath: "rings/latency.json"},
			{Bucket: "ring-store", Region: "eu-central-1"},
			// A key with no secret, or a secret with no key, signs nothing.
			{Bucket: "ring-store", Region: "eu-central-1", FilePath: "rings/latency.json", AccessKeyID: "key"},
			{Bucket: "ring-store", Region: "eu-central-1", FilePath: "rings/latency.json", SecretAccessKey: "secret"},
		} {
			config.Store.S3 = &broken
			Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrS3Store))
		}
		// The S3 store says what it takes, so its own words reach the user.
		config.Store.S3 = &statefulloadbalancingexporter.S3StoreConfig{Bucket: "ring-store", Region: "eu-central-1", FilePath: "/rings/latency.json"}
		Expect(config.Validate()).To(MatchError(s3.ErrPath))
		config.Store.S3 = &statefulloadbalancingexporter.S3StoreConfig{Bucket: "ring-store", Region: "eu-central-1", FilePath: "rings/latency.json", Endpoint: "minio:9000"}
		Expect(config.Validate()).To(MatchError(s3.ErrEndpoint))
		config.Store.S3 = &statefulloadbalancingexporter.S3StoreConfig{
			Bucket: "ring-store", Region: "auto", FilePath: "rings/latency.json", Endpoint: "https://storage.example.com",
			ForcePathStyle: true, AccessKeyID: "key", SecretAccessKey: "secret",
		}
		Expect(config.Validate()).To(Succeed())
	})

	It("needs a queue on disk, so a restart loses nothing", func() {
		config := sut.Valid()
		config.Queue.Storage = configstorage.ID{}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrNoQueueStorage))
	})

	It("needs a default routing key, with no empty name", func() {
		config := sut.Valid()
		config.RoutingKey.Default = nil
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrRoutingKey))
		config.RoutingKey.Default = []string{"route", ""}
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrRoutingKey))
	})

	It("refuses a signal's routing key that is an empty list or has an empty name (Peter, 2026-12-10, Q25)", func() {
		config := sut.FromYAML(map[string]any{"routing_key": map[string]any{"default": []any{"route"}, "profiles": []any{}}})
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrRoutingKey))
		for _, signal := range []string{"traces", "metrics", "logs", "profiles"} {
			config = sut.FromYAML(map[string]any{"routing_key": map[string]any{"default": []any{"route"}, signal: []any{"route", ""}}})
			Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrRoutingKey), signal)
		}
	})

	It("refuses a routing key for a signal it does not know", func() {
		Expect(sut.ReadYAML(map[string]any{"routing_key": map[string]any{"default": []any{"route"}, "spans": []any{"route"}}})).NotTo(Succeed())
	})

	It("refuses a version header name without x-, or with letters gRPC metadata does not allow", func() {
		config := sut.Valid()
		for _, name := range []string{"", "ring-version", "x-ring version", "x-ring+version"} {
			config.VersionHeader = name
			Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrVersionHeader), name)
		}
		config.VersionHeader = "x-ring"
		Expect(config.Validate()).To(Succeed())
	})

	It("refuses a start token header name the guard would refuse, or the version header's", func() {
		config := sut.Valid()
		Expect(config.StartTokenHeader).To(Equal("x-ring-start"))
		for _, name := range []string{"", "ring-start", "x-ring start", "X-Ring-Version"} {
			config.StartTokenHeader = name
			Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrStartTokenHeader), name)
		}
		config.StartTokenHeader = "x-start"
		Expect(config.Validate()).To(Succeed())
	})

	It("refuses a call kind header name the guard would refuse, or the name of either other header", func() {
		config := sut.Valid()
		Expect(config.CallKindHeader).To(Equal("x-ring-call"))
		for _, name := range []string{"", "ring-call", "x-ring call", "X-Ring-Version", "x-ring-start"} {
			config.CallKindHeader = name
			Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrCallKindHeader), name)
		}
		config.CallKindHeader = "x-call"
		Expect(config.Validate()).To(Succeed())
	})

	It("takes every compression the Collector's client takes, and refuses one it does not know (Q4, Peter, 2026-12-14)", func() {
		for _, kind := range []string{"none", "gzip", "zstd", "snappy", "deflate", "lz4"} {
			Expect(sut.FromYAML(map[string]any{"http": map[string]any{"compression": kind}}).Validate()).To(Succeed(), kind)
		}
		Expect(sut.ReadYAML(map[string]any{"http": map[string]any{"compression": "brotli"}})).NotTo(Succeed())
	})

	It("needs a timeout above zero", func() {
		config := sut.Valid()
		config.Timeout = 0
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrTimeout))
	})

	It("splits keys into 64 shards, each queue holding up to 128 MiB, by default (decision 32)", func() {
		Expect(sut.Default().Shards).To(Equal(64))
		Expect(sut.Default().Queue.ShardSizeMiB).To(Equal(128))
	})

	It("reads the shard count and the shard queue size from YAML", func() {
		config := sut.FromYAML(map[string]any{
			"routing_key": map[string]any{"default": []any{"route"}},
			"shards":      16,
			"queue":       map[string]any{"storage": "file_storage", "shard_size_mib": 32},
		})
		Expect(config.Shards).To(Equal(16))
		Expect(config.Queue.ShardSizeMiB).To(Equal(32))
	})

	It("needs at least one shard, and room for at least 1 MiB in each shard's queue", func() {
		config := sut.Valid()
		config.Shards = 0
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrShards))
		config.Shards = store.MaxShards + 1
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrShards))
		config = sut.Valid()
		config.Queue.ShardSizeMiB = 0
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrShardSize))
	})

	It("keeps no part after delivery by default (decision 37)", func() {
		Expect(sut.Default().Queue.Retention).To(BeZero())
	})

	It("reads how long to keep delivered parts from YAML, and refuses a time below zero", func() {
		config := sut.FromYAML(map[string]any{
			"routing_key": map[string]any{"default": []any{"route"}},
			"queue":       map[string]any{"storage": "file_storage", "retention": "10m"},
		})
		Expect(config.Queue.Retention).To(Equal(10 * time.Minute))
		config = sut.Valid()
		config.Queue.Retention = -time.Second
		Expect(config.Validate()).To(MatchError(statefulloadbalancingexporter.ErrRetention))
	})
})

type configSUT struct {
	factory exporter.Factory
}

func forConfig() configSUT {
	return configSUT{factory: statefulloadbalancingexporter.NewFactory()}
}

func (s configSUT) TypeInConfig() string { return s.factory.Type().String() }

func (s configSUT) Default() *statefulloadbalancingexporter.Config {
	return s.factory.CreateDefaultConfig().(*statefulloadbalancingexporter.Config)
}

// FromYAML reads settings as the Collector reads its YAML file, over the
// defaults.
// The routing key and the protocol come over the required settings of
// Valid, so a test can change one setting alone.
func (s configSUT) FromYAML(settings map[string]any) *statefulloadbalancingexporter.Config {
	config := s.Valid()
	config.RoutingKey = statefulloadbalancingexporter.RoutingKeyConfig{}
	if _, ok := settings["routing_key"]; !ok {
		config.RoutingKey.Default = []string{"route"}
	}
	Expect(confmap.NewFromStringMap(settings).Unmarshal(config)).WithOffset(1).To(Succeed())
	return config
}

// OverGRPCFromYAML reads a grpc block as the Collector reads its YAML
// file, over the required settings of Valid with its http block taken out.
func (s configSUT) OverGRPCFromYAML(block any) *statefulloadbalancingexporter.Config {
	config := s.Valid()
	config.HTTP = s.Default().HTTP
	config.Receivers.Static = []string{"a:4317"}
	Expect(confmap.NewFromStringMap(map[string]any{"grpc": block}).Unmarshal(config)).WithOffset(1).To(Succeed())
	return config
}

// ReadYAML reads settings as the Collector does, and gives its error.
func (s configSUT) ReadYAML(settings map[string]any) error {
	return confmap.NewFromStringMap(settings).Unmarshal(s.Default())
}

// Valid is the default config plus every required setting.
func (s configSUT) Valid() *statefulloadbalancingexporter.Config {
	config := s.Default()
	config.HTTP.GetOrInsertDefault()
	config.Receivers.Static = []string{"http://a:4318"}
	config.Store.InMemory = &statefulloadbalancingexporter.InMemoryConfig{}
	config.RoutingKey.Default = []string{"route"}
	config.Queue.Storage = configstorage.ID(component.MustNewID("file_storage"))
	return config
}
