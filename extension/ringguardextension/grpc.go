package ringguardextension

import (
	"context"
	"strconv"
	"strings"

	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// grpcGuard is the guard in front of a gRPC server's exports. It uses the
// same rules as the HTTP guard (receiver.Guard); only reading the version,
// answering and spotting a fence call are gRPC's own
// (docs/decisions/exporter.md, decision 10).
type grpcGuard struct {
	guard *receiver.Guard
	// gRPC metadata names are always in small letters.
	versionHeader string
	tokenHeader   string
}

func newGRPCGuard(guard *receiver.Guard, versionHeader, tokenHeader string) grpcGuard {
	return grpcGuard{guard: guard, versionHeader: strings.ToLower(versionHeader), tokenHeader: strings.ToLower(tokenHeader)}
}

// intercept lets an export without the version through (spec rule 6),
// answers a fence call itself, and lets any other export through only at
// or above the floor. A refusal is Unavailable, gRPC's 503.
func (g grpcGuard) intercept(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	incoming, _ := metadata.FromIncomingContext(ctx)
	values := incoming.Get(g.versionHeader)
	if len(values) == 0 {
		return handler(ctx, request)
	}
	if len(values) > 1 {
		return nil, status.Error(codes.InvalidArgument, "more than one "+g.versionHeader)
	}
	v, err := ring.ParseVersion(values[0])
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if isEmpty(request) {
		var token string
		if tokens := incoming.Get(g.tokenHeader); len(tokens) > 0 {
			token = tokens[0]
		}
		before, ok := g.guard.Fence(v, token)
		return g.answer(ctx, before, ok)
	}
	done, ok := g.guard.Admit(v)
	if !ok {
		return g.answer(ctx, g.guard.Floor(), false)
	}
	defer done()
	return handler(ctx, request)
}

// isEmpty says whether an export carries nothing: a fence call. The OTLP
// services of the Collector's data model hand the interceptor requests that
// can tell their encoded size; any other request is data.
func isEmpty(request any) bool {
	sized, ok := request.(interface{ SizeProto() int })
	return ok && sized.SizeProto() == 0
}

// answer gives the guard's own reply. It names floor under the version
// header in the reply's metadata, when it has one, and while closed the
// start token too, so the proposer can open the guard (store decision 24).
func (g grpcGuard) answer(ctx context.Context, floor ring.Version, ok bool) (any, error) {
	reply := metadata.MD{}
	// A header carries no 0, so a guard that has seen no version names none.
	if floor > 0 {
		reply.Set(g.versionHeader, strconv.FormatUint(uint64(floor), 10))
	}
	if token := g.guard.ClosedToken(); token != "" {
		reply.Set(g.tokenHeader, token)
	}
	// Setting metadata fails only for a name gRPC refuses, which the config
	// check rules out (receiver.ValidHeaderName), or after the reply has
	// gone, which cannot be: the guard answers before the service.
	_ = grpc.SetHeader(ctx, reply)
	if !ok {
		return nil, status.Error(codes.Unavailable, "refused by the ring guard")
	}
	return emptyReply{}, nil
}

// emptyReply is the guard's own answer to a fence call: an export reply
// with nothing in it, which is zero bytes for every signal. The
// Collector's gRPC encoding writes any value that can tell its encoded
// size and write itself.
type emptyReply struct{}

func (emptyReply) SizeProto() int              { return 0 }
func (emptyReply) MarshalProto([]byte) int     { return 0 }
func (emptyReply) UnmarshalProto([]byte) error { return nil }
