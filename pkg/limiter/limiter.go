package limiter

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Algorithm string

const (
	FixedWindow          Algorithm = "fixed_window"
	TokenBucket          Algorithm = "token_bucket"
	GCRA                 Algorithm = "gcra"
	SlidingWindowCounter Algorithm = "sliding_window_counter"
	SlidingWindowLog     Algorithm = "sliding_window_log"
)

var ErrInvalidLimit = errors.New("[limiter] invalid limit")

type Limit struct {
	Algorithm Algorithm
	Rate      int64
	Period    time.Duration
	Burst     int64
}

func (l Limit) Capacity() int64 {
	switch l.Algorithm {
	case TokenBucket, GCRA:
		if l.Burst > 0 {
			return l.Burst
		}
	}
	return l.Rate
}

type Result struct {
	Allowed    bool
	Limit      int64
	Remaining  int64
	ResetAfter time.Duration
	RetryAfter time.Duration
}

type Limiter interface {
	// Allow is AllowN with n = 1.
	Allow(ctx context.Context, key string, limit Limit) (Result, error)
	// AllowN consumes n units of the limit if they are all available.
	AllowN(ctx context.Context, key string, limit Limit, n int64) (Result, error)
}

func (a Algorithm) Valid() bool {
	switch a {
	case FixedWindow, TokenBucket, GCRA, SlidingWindowCounter, SlidingWindowLog:
		return true
	}
	return false
}

func (l Limit) Validate() error {
	if !l.Algorithm.Valid() {
		return fmt.Errorf("%w: unknown algorithm %q", ErrInvalidLimit, l.Algorithm)
	}
	return l.validate(1)
}

func (l Limit) validate(n int64) error {
	switch {
	case l.Rate <= 0:
		return fmt.Errorf("%w: rate must be positive, got %d", ErrInvalidLimit, l.Rate)
	case l.Period < time.Millisecond:
		return fmt.Errorf("%w: period must be at least 1ms, got %s", ErrInvalidLimit, l.Period)
	case l.Burst < 0:
		return fmt.Errorf("%w: burst must not be negative, got %d", ErrInvalidLimit, l.Burst)
	case n <= 0:
		return fmt.Errorf("%w: n must be positive, got %d", ErrInvalidLimit, n)
	case n > l.Capacity():
		return fmt.Errorf("%w: n=%d exceeds capacity %d and can never be allowed", ErrInvalidLimit, n, l.Capacity())
	}
	return nil
}
