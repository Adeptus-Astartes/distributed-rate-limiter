package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"connectrpc.com/connect"
	"connectrpc.com/grpchealth"
	"connectrpc.com/grpcreflect"
	"google.golang.org/protobuf/types/known/durationpb"

	ratelimiterv1 "github.com/Adeptus-Astartes/distributed-rate-limiter/gen/ratelimiter/v1"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/gen/ratelimiter/v1/ratelimiterv1connect"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

const logPrefix = "[server] "

type Rules interface {
	Current() *config.Config
}

type Limiter interface {
	AllowN(ctx context.Context, key string, limit limiter.Limit, n int64, policy resilience.Policy) (limiter.Result, error)
}

type Server struct {
	rules   Rules
	limiter Limiter
	health  *grpchealth.StaticChecker
}

var _ ratelimiterv1connect.RateLimitServiceHandler = (*Server)(nil)

func New(rules Rules, lim Limiter) *Server {
	return &Server{
		rules:   rules,
		limiter: lim,
		health:  grpchealth.NewStaticChecker(ratelimiterv1connect.RateLimitServiceName, envoyServiceName),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(ratelimiterv1connect.NewRateLimitServiceHandler(s))
	mux.Handle(envoyProcedure, connect.NewUnaryHandler(envoyProcedure, s.ShouldRateLimit))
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

	res, err := s.limiter.AllowN(ctx, rule.Key(cfg.Domain, descriptor), rule.Limit(), hits, rule.OnFailure)
	if errors.Is(err, limiter.ErrInvalidLimit) {
		return nil, limiter.Result{}, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if err != nil {
		slog.Error(logPrefix+"rate limit check failed", "rule", rule.Name, "err", err)
		return nil, limiter.Result{}, connect.NewError(connect.CodeUnavailable, errors.New(logPrefix+"rate limit backend unavailable"))
	}
	return rule, res, nil
}
