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
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

const logPrefix = "[server] "

type Rules interface {
	Current() *config.Config
}

type Server struct {
	rules   Rules
	limiter limiter.Limiter
	health  *grpchealth.StaticChecker
}

var _ ratelimiterv1connect.RateLimitServiceHandler = (*Server)(nil)

func New(rules Rules, lim limiter.Limiter) *Server {
	return &Server{
		rules:   rules,
		limiter: lim,
		health:  grpchealth.NewStaticChecker(ratelimiterv1connect.RateLimitServiceName),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(ratelimiterv1connect.NewRateLimitServiceHandler(s))
	mux.Handle(grpchealth.NewHandler(s.health))

	reflector := grpcreflect.NewStaticReflector(ratelimiterv1connect.RateLimitServiceName)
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

	cfg := s.rules.Current()
	rule, ok := cfg.Match(descriptor)
	if !ok {
		return connect.NewResponse(&ratelimiterv1.CheckResponse{Allowed: true}), nil
	}

	res, err := s.limiter.AllowN(ctx, rule.Key(cfg.Domain, descriptor), rule.Limit(), hits)
	if errors.Is(err, limiter.ErrInvalidLimit) {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if err != nil {
		slog.Error(logPrefix+"rate limit check failed", "rule", rule.Name, "err", err)
		return nil, connect.NewError(connect.CodeUnavailable, errors.New(logPrefix+"rate limit backend unavailable"))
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
