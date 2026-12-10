package statefulloadbalancingexporter

import (
	"errors"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configcompression"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/config/configtls"
	"golang.org/x/net/http/httpguts"
)

// compressNone sends without compression.
const compressNone = configcompression.Type("none")

// The routing keys, upstream's values for logs and traces
// (docs/decisions/exporter.md, decision 2).
const (
	routeByTraceID    = "traceID"
	routeByService    = "service"
	routeByAttributes = "attributes"
)

var (
	// ErrNoStore refuses a config without the store extension's name.
	ErrNoStore = errors.New("store: the name of the store extension is required")
	// ErrNoQueueStorage refuses a config whose queue is not on disk: a
	// restart would lose what is queued.
	ErrNoQueueStorage = errors.New("queue.storage: the name of a storage extension, such as file_storage, is required")
	// ErrRoutingKey refuses a routing key other than traceID, service and
	// attributes.
	ErrRoutingKey = errors.New("routing_key: must be traceID, service or attributes")
	// ErrRoutingAttributes refuses routing attributes without routing_key
	// attributes, and routing_key attributes without them, as upstream.
	ErrRoutingAttributes = errors.New("routing_attributes: required with routing_key attributes, and only then")
	// ErrVersionHeader refuses a version header name that HTTP does not
	// allow, such as an empty one or one with a space.
	ErrVersionHeader = errors.New("version_header: must be a valid HTTP header name")
	// ErrCompression refuses a compression other than gzip and none.
	ErrCompression = errors.New("compression: must be gzip or none")
	// ErrTimeout refuses a timeout of zero or less.
	ErrTimeout = errors.New("timeout: must be above zero")
)

// Config is the exporter's settings (docs/decisions/exporter.md, decision
// 2). Retries are not a setting: they go on forever.
type Config struct {
	// Store is the name of the store extension that holds the ring.
	Store component.ID `mapstructure:"store"`
	// RoutingKey says what a record's key is: traceID, service or
	// attributes.
	RoutingKey string `mapstructure:"routing_key"`
	// RoutingAttributes are the attribute names of the key, in order, with
	// routing_key attributes.
	RoutingAttributes []string `mapstructure:"routing_attributes"`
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

// QueueConfig is the queue's one setting.
type QueueConfig struct {
	// Storage is the name of the storage extension the queue lives in.
	Storage configstorage.ID `mapstructure:"storage"`
}

func defaultConfig() component.Config {
	return &Config{
		RoutingKey:    routeByTraceID,
		VersionHeader: receiver.DefaultVersionHeader,
		Timeout:       5 * time.Second,
		Compression:   configcompression.TypeGzip,
	}
}

// Validate refuses settings the exporter cannot work with.
func (c *Config) Validate() error {
	var errs []error
	if c.Store == (component.ID{}) {
		errs = append(errs, ErrNoStore)
	}
	if c.Queue.Storage == (configstorage.ID{}) {
		errs = append(errs, ErrNoQueueStorage)
	}
	switch c.RoutingKey {
	case routeByTraceID, routeByService:
		if len(c.RoutingAttributes) > 0 {
			errs = append(errs, ErrRoutingAttributes)
		}
	case routeByAttributes:
		if len(c.RoutingAttributes) == 0 {
			errs = append(errs, ErrRoutingAttributes)
		}
	default:
		errs = append(errs, ErrRoutingKey)
	}
	if !httpguts.ValidHeaderFieldName(c.VersionHeader) {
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
