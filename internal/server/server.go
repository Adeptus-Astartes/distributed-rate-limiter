package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpchealth"
	"connectrpc.com/grpcreflect"
	"connectrpc.com/otelconnect"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/protobuf/types/known/durationpb"

	ratelimiterv1 "github.com/Adeptus-Astartes/distributed-rate-limiter/gen/ratelimiter/v1"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/gen/ratelimiter/v1/ratelimiterv1connect"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/telemetry"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

const logPrefix = "[server] "

type Rules interface {
	Current() *config.Config
}

type Limiter interface {
	AllowN(ctx context.Context, key string, limit limiter.Limit, n int64, policy resilience.Policy) (resilience.Decision, error)
}

type Server struct {
	rules     Rules
	limiter   Limiter
	health    *grpchealth.StaticChecker
	metrics   *metrics
	telemetry *otelconnect.Interceptor
}

var _ ratelimiterv1connect.RateLimitServiceHandler = (*Server)(nil)

func New(rules Rules, lim Limiter) (*Server, error) {
	m, err := newMetrics()
	if err != nil {
		return nil, err
	}
	interceptor, err := otelconnect.NewInterceptor(
		otelconnect.WithDurationHistogramOptions(metric.WithExplicitBucketBoundaries(telemetry.LatencyBuckets...)),
	)
	if err != nil {
		return nil, fmt.Errorf(logPrefix+"otel interceptor: %w", err)
	}
	return &Server{
		rules:     rules,
		limiter:   lim,
		health:    grpchealth.NewStaticChecker(ratelimiterv1connect.RateLimitServiceName, envoyServiceName),
		metrics:   m,
		telemetry: interceptor,
	}, nil
}

func (s *Server) Handler() http.Handler {
	interceptors := connect.WithInterceptors(s.telemetry)
	mux := http.NewServeMux()
	mux.Handle(ratelimiterv1connect.NewRateLimitServiceHandler(s, interceptors))
	mux.Handle(envoyProcedure, connect.NewUnaryHandler(envoyProcedure, s.ShouldRateLimit, interceptors))
	mux.Handle(grpchealth.NewHandler(s.health))

	reflector := grpcreflect.NewStaticReflector(ratelimiterv1connect.RateLimitServiceName, envoyServiceName)
	mux.Handle(grpcreflect.NewHandlerV1(reflector))
	mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector))
	return mux
}

func (s *Server) Check(ctx context.Context, req *connect.Request[ratelimiterv1.CheckRequest]) (*connect.Response[ratelimiterv1.CheckResponse], error) {
	descriptor := config.Descriptor(req.Msg.GetEntries())
	if len(descriptor) == 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(logPrefix+"entries must not be empty"))
	}
	hits := req.Msg.GetHits()
	if hits < 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(logPrefix+"hits must not be negative"))
	}
	if hits == 0 {
		hits = 1
	}

	rule, res, err := s.decide(ctx, s.rules.Current(), descriptor, hits)
	if err != nil {
		return nil, err
	}
	if rule == nil {
		return connect.NewResponse(&ratelimiterv1.CheckResponse{Allowed: true}), nil
	}

	resp := connect.NewResponse(&ratelimiterv1.CheckResponse{
		Allowed:    res.Allowed,
		Rule:       rule.Name,
		Limit:      res.Limit,
		Remaining:  res.Remaining,
		ResetAfter: durationpb.New(res.ResetAfter),
		RetryAfter: durationpb.New(res.RetryAfter),
	})
	setRateLimitHeaders(resp.Header(), rule, res)
	return resp, nil
}

func (s *Server) decide(ctx context.Context, cfg *config.Config, descriptor config.Descriptor, hits int64) (*config.Rule, limiter.Result, error) {
	rule, ok := cfg.Match(descriptor)
	if !ok {
		return nil, limiter.Result{}, nil
	}

	start := time.Now()
	decision, err := s.limiter.AllowN(ctx, rule.Key(cfg.Domain, descriptor), rule.Limit(), hits, rule.OnFailure)
	s.metrics.observe(ctx, rule, decision, err, time.Since(start))
	res := decision.Result
	if errors.Is(err, limiter.ErrInvalidLimit) {
		return nil, limiter.Result{}, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if err != nil {
		slog.Error(logPrefix+"rate limit check failed", "rule", rule.Name, "err", err)
		return nil, limiter.Result{}, connect.NewError(connect.CodeUnavailable, errors.New(logPrefix+"rate limit backend unavailable"))
	}
	return rule, res, nil
}
