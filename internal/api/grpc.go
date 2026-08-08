package api

import (
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	atlasv1 "github.com/rajeev-chaurasia/atlas-control-plane/gen/atlas/v1"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

// GRPC adapts the shared core to atlas.v1.Jobs.
type GRPC struct {
	atlasv1.UnimplementedJobsServer
	s *Server
}

func (s *Server) GRPC() *GRPC { return &GRPC{s: s} }

// Interceptor records gRPC latency in the same histogram as HTTP, under the
// gRPC status code, so one SLO covers both transports.
func Interceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := h(ctx, req)
	route := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
	telemetry.APIRequests.WithLabelValues("grpc_"+strings.ToLower(route), "grpc_"+status.Code(err).String()).Observe(time.Since(start).Seconds())
	return resp, err
}

func token(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	for _, v := range md.Get("authorization") {
		if t, ok := strings.CutPrefix(v, "Bearer "); ok {
			return t
		}
	}
	return ""
}

func grpcErr(err error) error {
	var sh *ShedError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &sh):
		st := status.New(codes.ResourceExhausted, sh.Reason)
		if d, derr := st.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(sh.Retry)}); derr == nil {
			st = d
		}
		return st.Err()
	case errors.Is(err, ErrUnauthenticated):
		return status.Error(codes.Unauthenticated, err.Error())
	case errors.Is(err, ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, spec.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, store.ErrConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, ErrMoved):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	}
	return status.Error(codes.Unavailable, ErrUnavailable.Error())
}

var kinds = map[atlasv1.Kind]spec.Kind{atlasv1.Kind_KIND_TRAINING: spec.Training, atlasv1.Kind_KIND_INFERENCE: spec.Inference}
var priorities = map[atlasv1.Priority]spec.Priority{
	atlasv1.Priority_PRIORITY_HIGH: spec.High, atlasv1.Priority_PRIORITY_NORMAL: spec.Normal, atlasv1.Priority_PRIORITY_LOW: spec.Low,
}

func fromProto(p *atlasv1.Spec) spec.Spec {
	if p == nil {
		return spec.Spec{}
	}
	return spec.Spec{
		Kind: kinds[p.Kind], Name: p.Name, IdempotencyKey: p.IdempotencyKey, Priority: priorities[p.Priority],
		GPUs: int(p.Gpus), Image: p.Image, Command: p.Command, Args: p.Args, Replicas: int(p.Replicas), Port: int(p.Port),
		MaxAttempts: int(p.MaxAttempts), CPUMillis: int(p.CpuMillis), MemoryMiB: int(p.MemoryMib), PodAnnotations: p.PodAnnotations,
	}
}

func ts(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func toProto(v JobView) *atlasv1.Job {
	return &atlasv1.Job{
		Id: v.ID, Tenant: v.Tenant, State: string(v.State), Reason: v.Reason, Attempt: int32(v.Attempt),
		Object: v.Object, Namespace: v.Namespace, SubmittedAt: timestamppb.New(v.Submitted),
		AdmittedAt: ts(v.Admitted), RunningAt: ts(v.Running), FinishedAt: ts(v.Finished),
	}
}

func (g *GRPC) Submit(ctx context.Context, req *atlasv1.SubmitRequest) (*atlasv1.SubmitResponse, error) {
	v, err := g.s.Submit(ctx, token(ctx), fromProto(req.GetSpec()))
	if err != nil {
		return nil, grpcErr(err)
	}
	return &atlasv1.SubmitResponse{Job: toProto(v), Replayed: v.Idempotent}, nil
}

func (g *GRPC) Get(ctx context.Context, req *atlasv1.GetRequest) (*atlasv1.Job, error) {
	v, err := g.s.Get(ctx, token(ctx), req.GetId())
	if err != nil {
		return nil, grpcErr(err)
	}
	return toProto(v), nil
}

func (g *GRPC) Cancel(ctx context.Context, req *atlasv1.CancelRequest) (*atlasv1.Job, error) {
	v, err := g.s.Cancel(ctx, token(ctx), req.GetId())
	if err != nil {
		return nil, grpcErr(err)
	}
	return toProto(v), nil
}
