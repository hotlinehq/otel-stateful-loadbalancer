package statefulloadbalancingexporter

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/folder"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configcompression"
	"go.opentelemetry.io/collector/config/configgrpc"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/confmap"
)

// defaultCallKindHeader names the header that says what a call from the
// proposer is.
const defaultCallKindHeader = "x-ring-call"

var (
	// ErrProtocol refuses a config without a client block, or with both.
	ErrProtocol = errors.New("http or grpc: exactly one of them is required, holding the client settings of that protocol")
	// ErrEndpoint refuses a setting of the client block that names where
	// calls go: endpoint, grpc.authority or a fixed Host header. The
	// receivers list decides each call's address (exporter decision 35).
	ErrEndpoint = errors.New("endpoint, authority and a fixed Host header: not settings here, as the receivers list decides each call's address")
	// ErrHTTPTimeout refuses a timeout in the http block: the timeout at
	// the top holds for both protocols.
	ErrHTTPTimeout = errors.New("http.timeout: not a setting here, use timeout at the top")
	// ErrFixedHeader refuses a fixed header named as one of the ring's own
	// headers, which it would replace or add to calls without it.
	ErrFixedHeader = errors.New("headers: may not name version_header, start_token_header or call_kind_header")
	// ErrNoReceivers refuses a config that does not say where the
	// receivers are, or says it twice.
	ErrNoReceivers = errors.New("receivers: one of static, a list of the receivers' addresses, kubernetes, dns, dns_srv or file is required")
	// ErrKubernetesReceivers refuses Kubernetes receivers without a
	// service or a port, or with an address other than ip or dns.
	ErrKubernetesReceivers = errors.New("receivers.kubernetes: service and port are required, and address must be ip or dns")
	// ErrDNSReceivers refuses DNS receivers without a hostname or a port,
	// or with an interval or a timeout of zero or less.
	ErrDNSReceivers = errors.New("receivers.dns: hostname and port are required, and interval and timeout must be above zero")
	// ErrDNSSRVReceivers refuses DNS SRV receivers without a name, or with
	// an interval or a timeout of zero or less.
	ErrDNSSRVReceivers = errors.New("receivers.dns_srv: name is required, and interval and timeout must be above zero")
	// ErrFileReceivers refuses file receivers without a path, or with an
	// interval of zero or less.
	ErrFileReceivers = errors.New("receivers.file: path is required, and interval must be above zero")
	// ErrNoStore refuses a config that does not say where the ring is
	// kept, or says it twice.
	ErrNoStore = errors.New("store: one of in_memory, kubernetes, s3 or folder is required")
	// ErrS3Store refuses an S3 store without a bucket, a region or a file
	// path, or with a key and no secret, or a secret and no key. The S3
	// store itself says what file path and endpoint it takes.
	ErrS3Store = errors.New("store.s3: bucket, region and file_path are required, and access_key_id and secret_access_key go together")
	// ErrFolderStore refuses a folder store without a path. The folder
	// store itself says what path it takes.
	ErrFolderStore = errors.New("store.folder: path is required")
	// ErrNoQueueStorage refuses a config whose queue is not on disk: a
	// restart would lose what is queued.
	ErrNoQueueStorage = errors.New("queue.storage: the name of a storage extension, such as file_storage, is required")
	// ErrRoutingKey refuses a routing key without a default, or a list
	// that names nothing or has an empty name.
	ErrRoutingKey = errors.New("routing_key: default and each signal's list need one or more names, none empty")
	// ErrVersionHeader refuses a version header name receiver.ValidHeaderName
	// refuses.
	ErrVersionHeader = errors.New("version_header: must start with x- and have only letters, digits, dashes, underscores and dots")
	// ErrStartTokenHeader refuses a start token header name
	// receiver.ValidHeaderName refuses, or the version header's name.
	ErrStartTokenHeader = errors.New("start_token_header: must start with x-, have only letters, digits, dashes, underscores and dots, and differ from version_header")
	// ErrCallKindHeader refuses a call kind header name
	// receiver.ValidHeaderName refuses, or the name of either other header.
	ErrCallKindHeader = errors.New("call_kind_header: must start with x-, have only letters, digits, dashes, underscores and dots, and differ from version_header and start_token_header")
	// ErrTimeout refuses a timeout of zero or less.
	ErrTimeout = errors.New("timeout: must be above zero")
	// ErrShards refuses a shard count below 1 or above store.MaxShards.
	ErrShards = errors.New("shards: must be from 1 to 4096")
	// ErrShardSize refuses a shard queue limit below 1 MiB.
	ErrShardSize = errors.New("queue.shard_size_mib: must be at least 1")
	// ErrRetention refuses a retention below zero.
	ErrRetention = errors.New("queue.retention: must be 0, which keeps nothing, or more")
)

// Config is the exporter's settings (docs/decisions/exporter.md, decisions
// 6 to 12). Retries are not a setting: they go on forever.
type Config struct {
	// HTTP sends OTLP over HTTP with the Collector's own client settings,
	// as upstream's OTLP HTTP exporter takes them: auth, headers, tls,
	// compression and the rest. Every receiver gets the same ones
	// (decision 35).
	HTTP configoptional.Optional[confighttp.ClientConfig] `mapstructure:"http"`
	// GRPC sends OTLP over gRPC with the Collector's own client settings,
	// as upstream's load balancer takes them under protocol.otlp. Exactly
	// one of HTTP and GRPC is set.
	GRPC configoptional.Optional[configgrpc.ClientConfig] `mapstructure:"grpc"`
	// Receivers says where the receivers are.
	Receivers ReceiversConfig `mapstructure:"receivers"`
	// Store says where the ring and its version are kept.
	Store StoreConfig `mapstructure:"store"`
	// RoutingKey is the names whose values make a record's key, in order.
	RoutingKey RoutingKeyConfig `mapstructure:"routing_key"`
	// VersionHeader names the header that carries the ring's version.
	VersionHeader string `mapstructure:"version_header"`
	// StartTokenHeader names the header that carries a receiver's start
	// token, as the receivers' ring_guard names it.
	StartTokenHeader string `mapstructure:"start_token_header"`
	// CallKindHeader names the header that says what a call from the
	// proposer is: probe or fence. Guards do not read it yet; it lets a
	// service or a log tell these calls apart.
	CallKindHeader string `mapstructure:"call_kind_header"`
	// Timeout is how long one request to a receiver may take, over
	// either protocol.
	Timeout time.Duration `mapstructure:"timeout"`
	// Queue holds what is not yet sent, on disk.
	Queue QueueConfig `mapstructure:"queue"`
	// Shards is the shard count the proposer writes with each ring: a
	// key's shard is its hash modulo it, and each shard has one owner and
	// one queue (decision 32). Every sender uses the count of the ring in
	// use; a new count is a ring change, and each sender refiles its queue.
	Shards int `mapstructure:"shards"`
}

// ReceiversConfig says where the receivers are: one of Static, Kubernetes,
// DNS, DNSSRV or File (docs/decisions/exporter.md, decisions 11, 30 and
// 31).
type ReceiversConfig struct {
	// Static is a fixed list of receiver addresses: such as
	// http://receiver-0:4318 for http, receiver-0:4317 for grpc. A static
	// receiver is never known to be gone, so a ring change waits until
	// each old receiver answers.
	Static []string `mapstructure:"static"`
	// Kubernetes is the pods a service selects.
	Kubernetes *KubernetesReceiversConfig `mapstructure:"kubernetes"`
	// DNS is the addresses a name resolves to.
	DNS *DNSReceiversConfig `mapstructure:"dns"`
	// DNSSRV is the targets of a name's DNS SRV records.
	DNSSRV *DNSSRVReceiversConfig `mapstructure:"dns_srv"`
	// File is the addresses a YAML file lists.
	File *FileReceiversConfig `mapstructure:"file"`
}

// DNSSRVReceiversConfig is the targets of a name's SRV records, each with
// its own port. The ring holds each target's name and port; one the last
// good lookup no longer lists is gone (decision 31).
type DNSSRVReceiversConfig struct {
	// Name is the full SRV name, such as _otlp._tcp.receivers.internal.
	Name string `mapstructure:"name"`
	// Interval is how often the name is looked up: 5 seconds by default.
	Interval time.Duration `mapstructure:"interval"`
	// Timeout is how long one lookup may take: 1 second by default.
	Timeout time.Duration `mapstructure:"timeout"`
}

// Unmarshal reads the settings over the defaults, as the Collector reads
// its YAML file.
func (d *DNSSRVReceiversConfig) Unmarshal(conf *confmap.Conf) error {
	d.Interval, d.Timeout = 5*time.Second, time.Second
	return conf.Unmarshal(d)
}

func (d *DNSSRVReceiversConfig) valid() bool {
	return d.Name != "" && d.Interval > 0 && d.Timeout > 0
}

// FileReceiversConfig is a YAML file that lists the receivers' addresses,
// as static takes them, and ends with `...`. One the file no longer lists
// is gone (decision 31).
type FileReceiversConfig struct {
	// Path is where the file is.
	Path string `mapstructure:"path"`
	// Interval is how often the file is read: 5 seconds by default.
	Interval time.Duration `mapstructure:"interval"`
}

// Unmarshal reads the settings over the defaults, as the Collector reads
// its YAML file.
func (f *FileReceiversConfig) Unmarshal(conf *confmap.Conf) error {
	f.Interval = 5 * time.Second
	return conf.Unmarshal(f)
}

func (f *FileReceiversConfig) valid() bool { return f.Path != "" && f.Interval > 0 }

// DNSReceiversConfig is the addresses a name resolves to, each with one
// port, as upstream's DNS resolver takes them. The ring holds each
// address; one the last good lookup no longer lists is gone (decision 30).
type DNSReceiversConfig struct {
	// Hostname is the name to look up, such as a headless service's.
	Hostname string `mapstructure:"hostname"`
	// Port is the receivers' OTLP port.
	Port uint16 `mapstructure:"port"`
	// Interval is how often the name is looked up: 5 seconds by default.
	Interval time.Duration `mapstructure:"interval"`
	// Timeout is how long one lookup may take: 1 second by default.
	Timeout time.Duration `mapstructure:"timeout"`
}

// Unmarshal reads the settings over the defaults, as the Collector reads
// its YAML file.
func (d *DNSReceiversConfig) Unmarshal(conf *confmap.Conf) error {
	d.Interval, d.Timeout = 5*time.Second, time.Second
	return conf.Unmarshal(d)
}

func (d *DNSReceiversConfig) valid() bool {
	return d.Hostname != "" && d.Port != 0 && d.Interval > 0 && d.Timeout > 0
}

// kinds counts the kinds of service discovery set: exactly one is valid.
func (r ReceiversConfig) kinds() int {
	kinds := 0
	for _, set := range []bool{len(r.Static) > 0, r.Kubernetes != nil, r.DNS != nil, r.DNSSRV != nil, r.File != nil} {
		if set {
			kinds++
		}
	}
	return kinds
}

// The ways to reach a Kubernetes receiver (decisions 16 and 17).
const (
	// addressIP reaches a pod by its IP, from the pod watch.
	addressIP = "ip"
	// addressDNS reaches a pod by pod.service.namespace, which needs a
	// headless service.
	addressDNS = "dns"
)

// KubernetesReceiversConfig is the pods a service selects. The ring holds
// each pod's name, so a restarted pod keeps its keys; a pod is gone once
// its pod object is deleted (decision 16).
type KubernetesReceiversConfig struct {
	// Service is the service's name, or name.namespace for a service in
	// another namespace than the sender's.
	Service string `mapstructure:"service"`
	// Port is the receivers' OTLP port.
	Port uint16 `mapstructure:"port"`
	// Address is ip, the default, or dns (decision 17).
	Address string `mapstructure:"address"`
}

func (k *KubernetesReceiversConfig) valid() bool {
	return k.Service != "" && k.Port != 0 && (k.Address == "" || k.Address == addressIP || k.Address == addressDNS)
}

// RoutingKeyConfig is the routing key of every signal: Default, unless
// the signal has its own list (docs/decisions/exporter.md, decision 15).
type RoutingKeyConfig struct {
	Default  []string `mapstructure:"default"`
	Traces   []string `mapstructure:"traces"`
	Metrics  []string `mapstructure:"metrics"`
	Logs     []string `mapstructure:"logs"`
	Profiles []string `mapstructure:"profiles"`
}

// valid says whether Default names something, and each list a signal
// has names something too; no name is empty.
func (r RoutingKeyConfig) valid() bool {
	if r.Default == nil {
		return false
	}
	for _, names := range [][]string{r.Default, r.Traces, r.Metrics, r.Logs, r.Profiles} {
		if names != nil && (len(names) == 0 || slices.Contains(names, "")) {
			return false
		}
	}
	return true
}

// StoreConfig says where the ring is kept: one of InMemory, Kubernetes, S3
// or Folder (docs/decisions/exporter.md, decision 12; store decisions 29
// and 30).
type StoreConfig struct {
	// InMemory keeps the ring in this sender, for one sender only. The
	// whole state is kept on disk, in the queue's storage, so a restart
	// knows the ring its queue was routed with (decision 18).
	InMemory *InMemoryConfig `mapstructure:"in_memory"`
	// Kubernetes keeps the ring in a ConfigMap and the proposer role in a
	// Lease, both named after the exporter, for any number of senders.
	Kubernetes *KubernetesStoreConfig `mapstructure:"kubernetes"`
	// S3 keeps the ring and the proposer role in a bucket of any service
	// that speaks S3's API and honours conditional writes, for any number
	// of senders.
	S3 *S3StoreConfig `mapstructure:"s3"`
	// Folder keeps the ring and the proposer role in a folder of a file
	// system: a local disk for senders on one machine, or NFS 4.1 shared
	// by senders on many.
	Folder *FolderStoreConfig `mapstructure:"folder"`
}

// kinds counts the stores set.
func (s StoreConfig) kinds() int {
	n := 0
	for _, set := range []bool{s.InMemory != nil, s.Kubernetes != nil, s.S3 != nil, s.Folder != nil} {
		if set {
			n++
		}
	}
	return n
}

// InMemoryConfig has no settings: `in_memory: {}` turns it on.
type InMemoryConfig struct{}

// KubernetesStoreConfig is where the ConfigMap and the Lease live.
type KubernetesStoreConfig struct {
	// Namespace defaults to the sender pod's own.
	Namespace string `mapstructure:"namespace"`
}

// S3StoreConfig is the bucket and the file that keep the ring (store
// decision 29), with the names AWS and Mimir use.
type S3StoreConfig struct {
	// Bucket is the bucket's name.
	Bucket string `mapstructure:"bucket"`
	// FilePath is where in the bucket the state is, and its name, such as
	// rings/team-a/latency.json. Required, so deployments that share a
	// bucket each name their own ring. The proposer lease sits next to it,
	// as rings/team-a/latency.proposer.json.
	FilePath string `mapstructure:"file_path"`
	// Region is the region the signature names, such as eu-central-1;
	// auto for Cloudflare R2.
	Region string `mapstructure:"region"`
	// Endpoint is the service's address, such as http://minio:9000; empty
	// is AWS in Region.
	Endpoint string `mapstructure:"endpoint"`
	// ForcePathStyle puts the bucket in the path, not the host name, as
	// MinIO and some other services need.
	ForcePathStyle bool `mapstructure:"force_path_style"`
	// AccessKeyID and SecretAccessKey sign the calls, given with
	// ${env:NAME} or ${file:/path}. Without them, the store uses the pod's
	// AWS role: its service account role or EKS Pod Identity.
	AccessKeyID     string              `mapstructure:"access_key_id"`
	SecretAccessKey configopaque.String `mapstructure:"secret_access_key"`
}

// FolderStoreConfig is the folder that keeps the ring (store decision 30).
type FolderStoreConfig struct {
	// Path is the folder's absolute path, such as /var/lib/rings/latency.
	// It must exist when the Collector starts; deployments that share a
	// file system each name their own folder.
	Path string `mapstructure:"path"`
}

// problems are what is wrong with the settings, nil when nothing is.
func (c *FolderStoreConfig) problems() error {
	if c.Path == "" {
		return ErrFolderStore
	}
	if err := folder.CheckPath(c.Path); err != nil {
		return fmt.Errorf("store.folder: %w", err)
	}
	return nil
}

// problems are what is wrong with the settings, nil when nothing is.
func (c *S3StoreConfig) problems() error {
	var errs []error
	if c.Bucket == "" || c.Region == "" || c.FilePath == "" || (c.AccessKeyID == "") != (c.SecretAccessKey == "") {
		errs = append(errs, ErrS3Store)
	}
	var path error
	if c.FilePath != "" {
		path = s3.CheckPath(c.FilePath)
	}
	if err := errors.Join(path, s3.CheckEndpoint(c.Endpoint)); err != nil {
		errs = append(errs, fmt.Errorf("store.s3: %w", err))
	}
	return errors.Join(errs...)
}

// QueueConfig is the shard queues' settings.
type QueueConfig struct {
	// Storage is the name of the storage extension the queues live in.
	Storage configstorage.ID `mapstructure:"storage"`
	// ShardSizeMiB is the most each shard's queue may hold, in MiB, before
	// a batch with a part for it is refused.
	ShardSizeMiB int `mapstructure:"shard_size_mib"`
	// Retention is how long a part stays on disk after its owner took it,
	// so it can be sent again to an owner that is new to the shard or has
	// restarted (decision 36). 0, the default, keeps nothing: no probe
	// calls from senders, and no start token on data calls (decision 37).
	Retention time.Duration `mapstructure:"retention"`
}

func defaultConfig() component.Config {
	overHTTP := confighttp.NewDefaultClientConfig()
	overHTTP.Compression = configcompression.TypeGzip
	overGRPC := configgrpc.NewDefaultClientConfig()
	overGRPC.Compression = configcompression.TypeGzip
	return &Config{
		HTTP:             configoptional.Default(overHTTP),
		GRPC:             configoptional.Default(overGRPC),
		VersionHeader:    receiver.DefaultVersionHeader,
		StartTokenHeader: receiver.DefaultStartTokenHeader,
		CallKindHeader:   defaultCallKindHeader,
		Timeout:          5 * time.Second,
		Shards:           64,
		Queue:            QueueConfig{ShardSizeMiB: 128},
	}
}

// Validate refuses settings the exporter cannot work with.
func (c *Config) Validate() error {
	var errs []error
	errs = append(errs, c.clientErrors()...)
	if c.Receivers.kinds() != 1 {
		errs = append(errs, ErrNoReceivers)
	}
	if c.Receivers.Kubernetes != nil && !c.Receivers.Kubernetes.valid() {
		errs = append(errs, ErrKubernetesReceivers)
	}
	if c.Receivers.DNS != nil && !c.Receivers.DNS.valid() {
		errs = append(errs, ErrDNSReceivers)
	}
	if c.Receivers.DNSSRV != nil && !c.Receivers.DNSSRV.valid() {
		errs = append(errs, ErrDNSSRVReceivers)
	}
	if c.Receivers.File != nil && !c.Receivers.File.valid() {
		errs = append(errs, ErrFileReceivers)
	}
	if c.Store.kinds() != 1 {
		errs = append(errs, ErrNoStore)
	}
	if c.Store.S3 != nil {
		errs = append(errs, c.Store.S3.problems())
	}
	if c.Store.Folder != nil {
		errs = append(errs, c.Store.Folder.problems())
	}
	if c.Queue.Storage == (configstorage.ID{}) {
		errs = append(errs, ErrNoQueueStorage)
	}
	if !c.RoutingKey.valid() {
		errs = append(errs, ErrRoutingKey)
	}
	if !receiver.ValidHeaderName(c.VersionHeader) {
		errs = append(errs, ErrVersionHeader)
	}
	if !receiver.ValidHeaderName(c.StartTokenHeader) || strings.EqualFold(c.StartTokenHeader, c.VersionHeader) {
		errs = append(errs, ErrStartTokenHeader)
	}
	if !receiver.ValidHeaderName(c.CallKindHeader) || strings.EqualFold(c.CallKindHeader, c.VersionHeader) ||
		strings.EqualFold(c.CallKindHeader, c.StartTokenHeader) {
		errs = append(errs, ErrCallKindHeader)
	}
	if c.Timeout <= 0 {
		errs = append(errs, ErrTimeout)
	}
	if !store.ValidShards(c.Shards) {
		errs = append(errs, ErrShards)
	}
	if c.Queue.ShardSizeMiB < 1 {
		errs = append(errs, ErrShardSize)
	}
	if c.Queue.Retention < 0 {
		errs = append(errs, ErrRetention)
	}
	return errors.Join(errs...)
}

// clientErrors refuses a config without one client block, and the
// block's settings that clash with the exporter's own: endpoint, the
// http timeout, and fixed headers named as the ring's headers (decision
// 35). The Collector checks the rest of the block itself.
func (c *Config) clientErrors() []error {
	var errs []error
	var endpoint, authority string
	var headers configopaque.MapList
	overHTTP, overGRPC := c.HTTP.Get(), c.GRPC.Get()
	switch {
	case (overHTTP == nil) == (overGRPC == nil):
		return []error{ErrProtocol}
	case overHTTP != nil:
		endpoint, headers = overHTTP.Endpoint, overHTTP.Headers
		if overHTTP.Timeout != 0 {
			errs = append(errs, ErrHTTPTimeout)
		}
	default:
		endpoint, authority, headers = overGRPC.Endpoint, overGRPC.Authority, overGRPC.Headers
	}
	// The Collector's HTTP client sends a fixed Host header as the
	// request's host, and gRPC's authority stands for it too.
	fixedHost, fixedRingHeader := false, false
	for name := range headers.Iter {
		fixedHost = fixedHost || strings.EqualFold(name, "host")
		fixedRingHeader = fixedRingHeader || strings.EqualFold(name, c.VersionHeader) ||
			strings.EqualFold(name, c.StartTokenHeader) || strings.EqualFold(name, c.CallKindHeader)
	}
	if endpoint != "" || authority != "" || fixedHost {
		errs = append(errs, ErrEndpoint)
	}
	if fixedRingHeader {
		errs = append(errs, ErrFixedHeader)
	}
	return errs
}
