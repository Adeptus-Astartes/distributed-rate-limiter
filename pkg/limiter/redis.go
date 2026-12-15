package limiter

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/rueidis"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter/redisfn"
)

const logPrefix = "[limiter] "

// rl - rate limiter
const defaultKeyPrefix = "rl:"

type RedisLimiter struct {
	client rueidis.Client
	prefix string
}

// Interface compliance check
var _ Limiter = (*RedisLimiter)(nil)

type Option func(*RedisLimiter)

func WithKeyPrefix(prefix string) Option {
	return func(l *RedisLimiter) { l.prefix = prefix }
}

func NewRedis(ctx context.Context, client rueidis.Client, opts ...Option) (*RedisLimiter, error) {
	l := new(RedisLimiter{client: client, prefix: defaultKeyPrefix})
	for _, opt := range opts {
		opt(l)
	}
	if err := l.Load(ctx); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *RedisLimiter) Load(ctx context.Context) error {
	for addr, node := range l.client.Nodes() {
		
		primary, err := isPrimary(ctx, node)
		if err != nil {
			return fmt.Errorf(logPrefix + "role of %s: %w", addr, err)
		}
		if !primary {
			continue
		}

		cmd := node.B().FunctionLoad().Replace().FunctionCode(redisfn.Library).Build()
		if err := node.Do(ctx, cmd).Error(); err != nil {
			return fmt.Errorf(logPrefix + "load functions on %s: %w", addr, err)
		}
	}
	return nil
}

func isPrimary(ctx context.Context, node rueidis.Client) (bool, error) {
	role, err := node.Do(ctx, node.B().Role().Build()).ToArray()
	if err != nil {
		return false, err
	}
	if len(role) == 0 {
		return false, errors.New("empty ROLE reply")
	}
	name, err := role[0].ToString()
	if err != nil {
		return false, err
	}
	return name == "master", nil
}

func (l *RedisLimiter) Allow(ctx context.Context, key string, limit Limit) (Result, error) {
	return l.AllowN(ctx, key, limit, 1)
}

func (l *RedisLimiter) AllowN(ctx context.Context, key string, limit Limit, n int64) (Result, error) {
	if err := limit.validate(n); err != nil {
		return Result{}, err
	}

	rate := strconv.FormatInt(limit.Rate, 10)
	period := strconv.FormatInt(limit.Period.Milliseconds(), 10)
	capacity := strconv.FormatInt(limit.Capacity(), 10)
	hits := strconv.FormatInt(n, 10)

	var fn string
	var args []string

	switch limit.Algorithm {
	case FixedWindow:
		fn, args = redisfn.FixedWindow, []string{rate, period, hits}
	case TokenBucket:
		fn, args = redisfn.TokenBucket, []string{rate, period, capacity, hits}
	case GCRA:
		fn, args = redisfn.GCRA, []string{rate, period, capacity, hits}
	case SlidingWindowCounter:
		fn, args = redisfn.SlidingWindowCounter, []string{rate, period, hits}
	case SlidingWindowLog:
		fn, args = redisfn.SlidingWindowLog, []string{rate, period, hits}
	default:
		return Result{}, fmt.Errorf("%w: unknown algorithm %q", ErrInvalidLimit, limit.Algorithm)
	}

	vals, err := l.fcall(ctx, fn, l.redisKey(key), args)
	if err != nil {
		return Result{}, err
	}
	if len(vals) != 4 {
		return Result{}, fmt.Errorf(logPrefix+"%s returned %d values, want 4", fn, len(vals))
	}
	return Result{
		Allowed:    vals[0] == 1,
		Limit:      limit.Capacity(),
		Remaining:  vals[1],
		ResetAfter: time.Duration(vals[2]) * time.Millisecond,
		RetryAfter: time.Duration(vals[3]) * time.Millisecond,
	}, nil
}

func (l *RedisLimiter) fcall(ctx context.Context, fn, key string, args []string) ([]int64, error) {
	do := func() ([]int64, error) {
		cmd := l.client.B().Fcall().Function(fn).Numkeys(1).Key(key).Arg(args...).Build()
		return l.client.Do(ctx, cmd).AsIntSlice()
	}

	vals, err := do()
	if err != nil && isFunctionNotFound(err) {
		if loadErr := l.Load(ctx); loadErr != nil {
			return nil, loadErr
		}
		vals, err = do()
	}
	if err != nil {
		return nil, fmt.Errorf(logPrefix + "fcall %s: %w", fn, err)
	}
	return vals, nil
}

func (l *RedisLimiter) redisKey(key string) string {
	return l.prefix + "{" + key + "}"
}

func isFunctionNotFound(err error) bool {
	return strings.Contains(err.Error(), "Function not found")
}
