package server

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/telemetry"
)

const instrumentationName = "github.com/Adeptus-Astartes/distributed-rate-limiter/internal/server"

type metrics struct {
	decisions metric.Int64Counter
	duration  metric.Float64Histogram
}

func newMetrics() (*metrics, error) {
	meter := otel.Meter(instrumentationName)
	decisions, err := meter.Int64Counter("ratelimiter.decisions",
		metric.WithUnit("{decision}"),
		metric.WithDescription("Rate limit decisions by rule, outcome and source."))
	if err != nil {
		return nil, fmt.Errorf(logPrefix+"decisions counter: %w", err)
	}
	duration, err := meter.Float64Histogram("ratelimiter.decision.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Time to reach a rate limit decision."),
		metric.WithExplicitBucketBoundaries(telemetry.LatencyBuckets...))
	if err != nil {
		return nil, fmt.Errorf(logPrefix+"duration histogram: %w", err)
	}
	return &metrics{decisions: decisions, duration: duration}, nil
}

func (m *metrics) observe(ctx context.Context, rule *config.Rule, d resilience.Decision, err error, elapsed time.Duration) {
	source := string(d.Source)
	if err != nil {
		source = "error"
	}
	attrs := []attribute.KeyValue{
		attribute.String("rule", rule.Name),
		attribute.String("source", source),
		attribute.Bool("allowed", err == nil && d.Allowed),
	}
	m.decisions.Add(ctx, 1, metric.WithAttributes(attrs...))
	m.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(attribute.String("source", source)))

	trace.SpanFromContext(ctx).SetAttributes(append(attrs,
		attribute.String("on_failure", string(rule.OnFailure)),
		attribute.Int64("remaining", d.Remaining),
	)...)
}
