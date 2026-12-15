package resilience

import (
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"golang.org/x/time/rate"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

type Local struct {
	share   float64
	mu      sync.Mutex
	buckets *expirable.LRU[string, *localBucket]
}

type localBucket struct {
	limit  limiter.Limit
	tokens *rate.Limiter
}

func NewLocal(size int, idle time.Duration, share float64) *Local {
	return &Local{
		share:   share,
		buckets: expirable.NewLRU[string, *localBucket](size, nil, idle),
	}
}

func (l *Local) AllowN(key string, limit limiter.Limit, n int64) limiter.Result {
	now := time.Now()
	b := l.bucket(key, limit)
	res := limiter.Result{Limit: int64(b.tokens.Burst())}

	if b.tokens.AllowN(now, int(n)) {
		res.Allowed = true
	} else {
		reservation := b.tokens.ReserveN(now, int(n))
		res.RetryAfter = limit.Period
		if reservation.OK() {
			res.RetryAfter = reservation.DelayFrom(now)
		}
		reservation.CancelAt(now)
	}

	available := max(b.tokens.TokensAt(now), 0)
	res.Remaining = int64(available)
	missing := float64(b.tokens.Burst()) - available
	res.ResetAfter = time.Duration(missing / float64(b.tokens.Limit()) * float64(time.Second))
	return res
}

func (l *Local) bucket(key string, limit limiter.Limit) *localBucket {
	l.mu.Lock()
	defer l.mu.Unlock()

	if b, ok := l.buckets.Get(key); ok && b.limit == limit {
		return b
	}
	perSecond := float64(limit.Rate) * l.share / limit.Period.Seconds()
	burst := max(int(float64(limit.Capacity())*l.share), 1)
	b := &localBucket{limit: limit, tokens: rate.NewLimiter(rate.Limit(perSecond), burst)}
	l.buckets.Add(key, b)
	return b
}
