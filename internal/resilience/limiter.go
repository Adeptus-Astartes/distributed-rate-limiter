package resilience

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/sony/gobreaker/v2"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

const logPrefix = "[resilience] "

type options struct {
	timeout          time.Duration
	failureThreshold uint32
	openTimeout      time.Duration
	localShare       float64
	cacheSize        int
	cacheMaxAge      time.Duration
}

type Option func(*options)

func WithTimeout(d time.Duration) Option {
	return func(o *options) { o.timeout = d }
}

func WithBreaker(failureThreshold uint32, openTimeout time.Duration) Option {
	return func(o *options) {
		o.failureThreshold = failureThreshold
		o.openTimeout = openTimeout
	}
}

func WithLocalShare(share float64) Option {
	return func(o *options) { o.localShare = share }
}

func WithCache(size int, maxAge time.Duration) Option {
	return func(o *options) {
		o.cacheSize = size
		o.cacheMaxAge = maxAge
	}
}

type Limiter struct {
	backend     limiter.Limiter
	breaker     *gobreaker.CircuitBreaker[limiter.Result]
	local       *Local
	denies      *DenyCache
	timeout     time.Duration
	openTimeout time.Duration
}

func New(backend limiter.Limiter, opts ...Option) *Limiter {
	o := options{
		timeout:          50 * time.Millisecond,
		failureThreshold: 5,
		openTimeout:      5 * time.Second,
		localShare:       1,
		cacheSize:        100_000,
		cacheMaxAge:      time.Minute,
	}
	for _, opt := range opts {
		opt(&o)
	}

	breaker := gobreaker.NewCircuitBreaker[limiter.Result](gobreaker.Settings{
		Name:        "redis",
		MaxRequests: 1,
		Timeout:     o.openTimeout,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return counts.ConsecutiveFailures >= o.failureThreshold
		},
		IsExcluded: func(err error) bool {
			return errors.Is(err, limiter.ErrInvalidLimit) || errors.Is(err, context.Canceled)
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			slog.Warn(logPrefix+"circuit breaker state changed", "breaker", name, "from", from.String(), "to", to.String())
		},
	})

	return &Limiter{
		backend:     backend,
		breaker:     breaker,
		local:       NewLocal(o.cacheSize, o.cacheMaxAge, o.localShare),
		denies:      NewDenyCache(o.cacheSize, o.cacheMaxAge),
		timeout:     o.timeout,
		openTimeout: o.openTimeout,
	}
}

func (l *Limiter) AllowN(ctx context.Context, key string, limit limiter.Limit, n int64, policy Policy) (limiter.Result, error) {
	now := time.Now()
	if res, ok := l.denies.Get(key, limit, n, now); ok {
		return res, nil
	}

	res, err := l.breaker.Execute(func() (limiter.Result, error) {
		ctx, cancel := context.WithTimeout(ctx, l.timeout)
		defer cancel()
		return l.backend.AllowN(ctx, key, limit, n)
	})
	if err == nil {
		l.denies.Put(key, limit, n, res, now)
		return res, nil
	}
	if errors.Is(err, limiter.ErrInvalidLimit) || ctx.Err() != nil {
		return limiter.Result{}, err
	}

	slog.Debug(logPrefix+"backend failed, using fallback", "key", key, "policy", string(policy), "err", err)
	return l.fallback(key, limit, n, policy), nil
}

func (l *Limiter) fallback(key string, limit limiter.Limit, n int64, policy Policy) limiter.Result {
	capacity := limit.Capacity()
	switch policy {
	case FailOpen:
		return limiter.Result{Allowed: true, Limit: capacity, Remaining: capacity - n}
	case FailClosed:
		return limiter.Result{Limit: capacity, ResetAfter: l.openTimeout, RetryAfter: l.openTimeout}
	default:
		return l.local.AllowN(key, limit, n)
	}
}
