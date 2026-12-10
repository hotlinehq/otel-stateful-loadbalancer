package statefulloadbalancingexporter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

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
	if config.Protocol == protocolHTTP {
		// The TLS settings say whether to use TLS, as they do for gRPC.
		k.scheme = "https"
		if config.TLS.Insecure {
			k.scheme = "http"
		}
	}
	return k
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
