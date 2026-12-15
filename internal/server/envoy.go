package server

import (
	"context"
	"math"
	"strconv"
	"time"

	"connectrpc.com/connect"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	ratelimitv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/common/ratelimit/v3"
	rlsv3 "github.com/envoyproxy/go-control-plane/envoy/service/ratelimit/v3"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
)

const (
	envoyServiceName = "envoy.service.ratelimit.v3.RateLimitService"
	envoyProcedure   = "/" + envoyServiceName + "/ShouldRateLimit"
)

var envoyUnits = []struct {
	period time.Duration
	unit   rlsv3.RateLimitResponse_RateLimit_Unit
}{
	{24 * time.Hour, rlsv3.RateLimitResponse_RateLimit_DAY},
	{time.Hour, rlsv3.RateLimitResponse_RateLimit_HOUR},
	{time.Minute, rlsv3.RateLimitResponse_RateLimit_MINUTE},
	{time.Second, rlsv3.RateLimitResponse_RateLimit_SECOND},
}

func (s *Server) ShouldRateLimit(ctx context.Context, req *connect.Request[rlsv3.RateLimitRequest]) (*connect.Response[rlsv3.RateLimitResponse], error) {
	msg := req.Msg
	cfg := s.rules.Current()
	resp := &rlsv3.RateLimitResponse{OverallCode: rlsv3.RateLimitResponse_OK}
	var retryAfter time.Duration

	for _, d := range msg.GetDescriptors() {
		status := &rlsv3.RateLimitResponse_DescriptorStatus{Code: rlsv3.RateLimitResponse_OK}
		resp.Statuses = append(resp.Statuses, status)

		descriptor := envoyDescriptor(d)
		if msg.GetDomain() != cfg.Domain || len(descriptor) == 0 {
			continue
		}

		rule, res, err := s.decide(ctx, cfg, descriptor, envoyHits(msg, d))
		if err != nil {
			return nil, err
		}
		if rule == nil {
			continue
		}

		status.CurrentLimit = envoyLimit(rule)
		status.LimitRemaining = toUint32(res.Remaining)
		status.DurationUntilReset = durationpb.New(res.ResetAfter)
		if !res.Allowed {
			status.Code = rlsv3.RateLimitResponse_OVER_LIMIT
			resp.OverallCode = rlsv3.RateLimitResponse_OVER_LIMIT
			retryAfter = max(retryAfter, res.RetryAfter)
		}
	}

	if resp.OverallCode == rlsv3.RateLimitResponse_OVER_LIMIT {
		resp.ResponseHeadersToAdd = []*corev3.HeaderValue{
			{Key: "retry-after", Value: strconv.FormatInt(ceilSeconds(retryAfter), 10)},
		}
	}
	return connect.NewResponse(resp), nil
}

func envoyDescriptor(d *ratelimitv3.RateLimitDescriptor) config.Descriptor {
	descriptor := make(config.Descriptor, len(d.GetEntries()))
	for _, e := range d.GetEntries() {
		if e.GetKey() != "" {
			descriptor[e.GetKey()] = e.GetValue()
		}
	}
	return descriptor
}

func envoyHits(req *rlsv3.RateLimitRequest, d *ratelimitv3.RateLimitDescriptor) int64 {
	if h := d.GetHitsAddend().GetValue(); h > 0 {
		return int64(min(h, math.MaxInt64))
	}
	if h := req.GetHitsAddend(); h > 0 {
		return int64(h)
	}
	return 1
}

func envoyLimit(rule *config.Rule) *rlsv3.RateLimitResponse_RateLimit {
	limit := &rlsv3.RateLimitResponse_RateLimit{
		Name:            rule.Name,
		RequestsPerUnit: toUint32(rule.Rate),
	}
	for _, u := range envoyUnits {
		if rule.Period%u.period == 0 {
			limit.Unit = u.unit
			if multiplier := int64(rule.Period / u.period); multiplier > 1 {
				limit.UnitMultiplier = wrapperspb.UInt32(toUint32(multiplier))
			}
			break
		}
	}
	return limit
}

func toUint32(v int64) uint32 {
	return uint32(min(max(v, 0), math.MaxUint32))
}
