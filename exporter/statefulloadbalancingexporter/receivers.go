package statefulloadbalancingexporter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/discovery"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/kube"
	"k8s.io/apimachinery/pkg/util/validation"
)

// errNoAddress keeps a part for a receiver that has no address yet, such
// as a pod not yet given an IP.
var errNoAddress = errors.New("the receiver has no address yet")

// errNotAPodName keeps a part for a ring member that cannot be a pod
// name. The ring comes from the store, and whoever can write the store
// must not add a host, port or path to a pod's address.
var errNotAPodName = errors.New("the ring names a receiver that is not a pod name")

// receivers is where the receivers are: which ones the ring should have,
// which of them are gone for good, and how to reach each one.
type receivers interface {
	Wanted() []string
	Gone(ctx context.Context, names []string) ([]string, error)
	address(name string) (string, error)
}

// staticReceivers are a fixed list of addresses. Each is named by its
// address, and none is ever known to be gone: a ring change waits until
// each old receiver answers (decision 11).
type staticReceivers []string

func (s staticReceivers) Wanted() []string { return s }

func (staticReceivers) Gone(context.Context, []string) ([]string, error) { return nil, nil }

// address gives the name itself. It need not be on today's list: a
// receiver of the ring in use that left the list is still sent its keys
// and fenced until the change commits. The transport checks its form.
func (staticReceivers) address(name string) (string, error) { return name, nil }

// kubernetesReceivers are the pods a service selects, named by pod name
// and reached by pod IP or pod.service.namespace (decisions 16 and 17).
type kubernetesReceivers struct {
	*kube.Pods

	service, namespace string
	port               string
	byDNS              bool
	// scheme is http or https for OTLP over HTTP, and "" for gRPC, which
	// takes host and port.
	scheme string
}

func (k *kubernetesReceivers) address(name string) (string, error) {
	// A pod name is one DNS label, so it cannot add a host, a port or a
	// path to the address.
	if len(validation.IsDNS1123Label(name)) > 0 {
		return "", fmt.Errorf("%w: %q", errNotAPodName, name)
	}
	host := name + "." + k.service + "." + k.namespace
	if !k.byDNS {
		host = k.IP(name)
		if host == "" {
			return "", fmt.Errorf("%w: %s", errNoAddress, name)
		}
	}
	address := net.JoinHostPort(host, k.port)
	if k.scheme == "" {
		return address, nil
	}
	return k.scheme + "://" + address, nil
}

// serviceAndNamespace reads a service setting, name or name.namespace,
// with the sender's own namespace as the default, as upstream's
// loadbalancing exporter reads it.
func serviceAndNamespace(service, own string) (string, string) {
	name, namespace, found := strings.Cut(service, ".")
	if !found {
		return name, own
	}
	return name, namespace
}

func newKubernetesReceivers(pods *kube.Pods, config *Config, ownNamespace string) *kubernetesReceivers {
	settings := config.Receivers.Kubernetes
	service, namespace := serviceAndNamespace(settings.Service, ownNamespace)
	k := &kubernetesReceivers{
		Pods: pods, service: service, namespace: namespace,
		port:  strconv.Itoa(int(settings.Port)),
		byDNS: settings.Address == addressDNS,
	}
	k.scheme = schemeOf(config)
	return k
}

// schemeOf is http or https for OTLP over HTTP, as the TLS settings say,
// as they do for gRPC; and "" for gRPC, which takes host and port.
func schemeOf(config *Config) string {
	switch {
	case config.Protocol != protocolHTTP:
		return ""
	case config.TLS.Insecure:
		return "http"
	default:
		return "https"
	}
}

// errNotListable keeps a part for a ring member the configured discovery
// could not have listed, such as a name with a path for DNS. The ring
// comes from the store, and whoever can write the store must not add a
// path or a user name to a receiver's address.
var errNotListable = errors.New("the ring names a receiver its service discovery could not list")

// foundReceivers are the receivers a lookup finds: DNS addresses, DNS SRV
// targets or the addresses in a file (decisions 30 and 31).
type foundReceivers struct {
	*discovery.Receivers

	addressOf addressOf
}

func (f foundReceivers) address(name string) (string, error) { return f.addressOf(name) }

// lookup is one kind of discovery that a lookup feeds: what finds the
// receivers, how often, and how to reach one.
type lookup struct {
	find      discovery.Lookup
	interval  time.Duration
	timeout   time.Duration
	addressOf addressOf
}

// lookupOf gives the lookup the config names, if it names one.
func lookupOf(config *Config) (lookup, bool) {
	scheme := schemeOf(config)
	settings := config.Receivers
	switch {
	case settings.DNS != nil:
		return lookup{
			find:     discovery.Addresses(net.DefaultResolver, settings.DNS.Hostname, settings.DNS.Port),
			interval: settings.DNS.Interval, timeout: settings.DNS.Timeout,
			addressOf: inURL(scheme, discovery.IsAddress),
		}, true
	case settings.DNSSRV != nil:
		return lookup{
			find:     discovery.ServiceRecords(net.DefaultResolver, settings.DNSSRV.Name),
			interval: settings.DNSSRV.Interval, timeout: settings.DNSSRV.Timeout,
			addressOf: inURL(scheme, discovery.IsServiceTarget),
		}, true
	case settings.File != nil:
		// An address in the file is written as static takes it, and used
		// as written: the transport checks its form at each send, as for
		// static (decision 26).
		return lookup{
			find:     discovery.File(settings.File.Path, usableBy(config.Protocol)),
			interval: settings.File.Interval, timeout: settings.File.Interval,
			addressOf: staticReceivers(nil).address,
		}, true
	default:
		return lookup{}, false
	}
}

// inURL reaches a receiver named host:port, once listable says its
// discovery could have listed that name.
func inURL(scheme string, listable func(name string) bool) addressOf {
	return func(name string) (string, error) {
		if !listable(name) {
			return "", fmt.Errorf("%w: %q", errNotListable, name)
		}
		if scheme == "" {
			return name, nil
		}
		return scheme + "://" + name, nil
	}
}

// usableBy says whether the protocol can use an address written as static
// takes it.
func usableBy(protocol string) func(address string) bool {
	if protocol == protocolGRPC {
		return isHostAndPort
	}
	return func(address string) bool {
		_, err := httpTarget(address)
		return err == nil
	}
}

// fencing is what the proposer needs of the receivers: the list, the gone
// check, and the fence call, sent over the exporter's own protocol.
type fencing struct {
	receivers
	transport transport
}

func (f fencing) Fence(ctx context.Context, receiver string, v ring.Version, token string) (bool, string, error) {
	return f.transport.fence(ctx, receiver, v, token)
}
