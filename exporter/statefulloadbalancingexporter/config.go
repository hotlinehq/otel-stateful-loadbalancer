package statefulloadbalancingexporter

import (
	"errors"
	"slices"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configcompression"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/config/configtls"
)

// compressNone sends without compression.
const compressNone = configcompression.Type("none")

// protocolHTTP is OTLP over HTTP (docs/decisions/exporter.md, decision
// 10).
const protocolHTTP = "http"

var (
	// ErrProtocol refuses a protocol other than grpc and http.
	ErrProtocol = errors.New("protocol: must be grpc or http")
	// ErrNoReceivers refuses a config that does not say where the
	// receivers are.
	ErrNoReceivers = errors.New("receivers: static must list the receivers' addresses")
	// ErrNoStore refuses a config that does not say where the ring is kept.
	ErrNoStore = errors.New("store: in_memory is required")
	// ErrNoQueueStorage refuses a config whose queue is not on disk: a
	// restart would lose what is queued.
	ErrNoQueueStorage = errors.New("queue.storage: the name of a storage extension, such as file_storage, is required")
	// ErrRoutingKey refuses a routing key without a default, or a list
	// that names nothing or has an empty name.
	ErrRoutingKey = errors.New("routing_key: default and each signal's list need one or more names, none empty")
	// ErrVersionHeader refuses a version header name receiver.ValidHeaderName
	// refuses.
	ErrVersionHeader = errors.New("version_header: must start with x- and have only letters, digits, dashes, underscores and dots")
	// ErrCompression refuses a compression other than gzip and none.
	ErrCompression = errors.New("compression: must be gzip or none")
	// ErrTimeout refuses a timeout of zero or less.
	ErrTimeout = errors.New("timeout: must be above zero")
)

// Config is the exporter's settings (docs/decisions/exporter.md, decisions
// 6 to 12). Retries are not a setting: they go on forever.
type Config struct {
	// Protocol is how data reaches the receivers: grpc or http.
	Protocol string `mapstructure:"protocol"`
	// Receivers says where the receivers are.
	Receivers ReceiversConfig `mapstructure:"receivers"`
	// Store says where the ring and its version are kept.
	Store StoreConfig `mapstructure:"store"`
	// RoutingKey is the names whose values make a record's key, in order.
	RoutingKey RoutingKeyConfig `mapstructure:"routing_key"`
	// VersionHeader names the header that carries the ring's version.
	VersionHeader string `mapstructure:"version_header"`
	// Timeout is how long one request to a receiver may take.
	Timeout time.Duration `mapstructure:"timeout"`
	// Compression is gzip or none.
	Compression configcompression.Type `mapstructure:"compression"`
	// TLS is the Collector's usual client TLS settings.
	TLS configtls.ClientConfig `mapstructure:"tls"`
	// Queue holds what is not yet sent, on disk.
	Queue QueueConfig `mapstructure:"queue"`
}

// ReceiversConfig says where the receivers are; kubernetes and dns come
// later.
type ReceiversConfig struct {
	// Static is a fixed list of receiver addresses: such as
	// http://receiver-0:4318 for http, receiver-0:4317 for grpc.
	Static []string `mapstructure:"static"`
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

// StoreConfig says where the ring is kept; kubernetes comes later.
type StoreConfig struct {
	// InMemory keeps the ring in this sender, for one sender only. Its
	// version is kept on disk, in the queue's storage, so a restart never
	// starts below the version the receivers hold.
	InMemory *InMemoryConfig `mapstructure:"in_memory"`
}

// InMemoryConfig has no settings: `in_memory: {}` turns it on.
type InMemoryConfig struct{}

// QueueConfig is the queue's one setting.
type QueueConfig struct {
	// Storage is the name of the storage extension the queue lives in.
	Storage configstorage.ID `mapstructure:"storage"`
}

func defaultConfig() component.Config {
	return &Config{
		VersionHeader: receiver.DefaultVersionHeader,
		Timeout:       5 * time.Second,
		Compression:   configcompression.TypeGzip,
	}
}

// Validate refuses settings the exporter cannot work with.
func (c *Config) Validate() error {
	var errs []error
	if c.Protocol != protocolHTTP && c.Protocol != protocolGRPC {
		errs = append(errs, ErrProtocol)
	}
	if len(c.Receivers.Static) == 0 {
		errs = append(errs, ErrNoReceivers)
	}
	if c.Store.InMemory == nil {
		errs = append(errs, ErrNoStore)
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
	if c.Compression != configcompression.TypeGzip && c.Compression != compressNone {
		errs = append(errs, ErrCompression)
	}
	if c.Timeout <= 0 {
		errs = append(errs, ErrTimeout)
	}
	return errors.Join(errs...)
}
