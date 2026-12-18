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
	var named string
	if tokens := incoming.Get(g.tokenHeader); len(tokens) > 0 {
		named = tokens[0]
	}
	values := incoming.Get(g.versionHeader)
	if len(values) == 0 {
		g.setHeader(ctx, g.floorAndTokenMetadata(named))
		return handler(ctx, request)
	}
	if len(values) > 1 {
		g.setHeader(ctx, g.floorAndTokenMetadata(""))
		return nil, status.Error(codes.InvalidArgument, "more than one "+g.versionHeader)
	}
	v, err := ring.ParseVersion(values[0])
	if err != nil {
		g.setHeader(ctx, g.floorAndTokenMetadata(""))
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if isEmpty(request) {
		// A fence call's answer names the token only while closed: the
		// proposer reads a named token as "closed".
		return g.answer(ctx, g.guard.Fence(v, named), "")
	}
	done, ok := g.guard.AdmitNamingToken(v, named)
	if !ok {
		return g.answer(ctx, false, named)
	}
	defer done()
	g.setHeader(ctx, g.floorAndTokenMetadata(named))
	return handler(ctx, request)
}

// floorAndTokenMetadata names the floor under the version header, so every
// answer says how far the receiver has gone (store decision 24). A header
// carries no 0, so a guard that has seen no version names none. While
// closed it names the start token too, so the proposer can open the guard
// from any answer, a probe call's included: an empty export without the
// version, which passes to the service. When the call named a token, as
// a sender that keeps parts does, it names its own, open or closed.
func (g grpcGuard) floorAndTokenMetadata(named string) metadata.MD {
	reply := metadata.MD{}
	if floor := g.guard.Floor(); floor > 0 {
		reply.Set(g.versionHeader, strconv.FormatUint(uint64(floor), 10))
	}
	if token := g.guard.AnswerToken(named != ""); token != "" {
		reply.Set(g.tokenHeader, token)
	}
	return reply
}

// setHeader adds reply to the answer's metadata. It fails only for a name
// gRPC refuses, which the config check rules out (receiver.ValidHeaderName),
// or after the answer has gone, which cannot be: the guard sets it before
// the service runs or answers.
func (grpcGuard) setHeader(ctx context.Context, reply metadata.MD) {
	_ = grpc.SetHeader(ctx, reply)
}

// isEmpty says whether an export carries nothing: a fence call. The OTLP
// services of the Collector's data model hand the interceptor requests that
// can tell their encoded size; any other request is data.
func isEmpty(request any) bool {
	sized, ok := request.(interface{ SizeProto() int })
	return ok && sized.SizeProto() == 0
}

// answer gives the guard's own reply, naming the floor, and the start
// token as floorAndTokenMetadata does.
func (g grpcGuard) answer(ctx context.Context, ok bool, named string) (any, error) {
	g.setHeader(ctx, g.floorAndTokenMetadata(named))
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
