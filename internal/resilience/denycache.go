package resilience

import (
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

type DenyCache struct {
	entries *expirable.LRU[string, denial]
}

type denial struct {
	limit  limiter.Limit
	hits   int64
	result limiter.Result
	at     time.Time
	until  time.Time
}

func NewDenyCache(size int, maxAge time.Duration) *DenyCache {
	return &DenyCache{entries: expirable.NewLRU[string, denial](size, nil, maxAge)}
}

func (c *DenyCache) Get(key string, limit limiter.Limit, n int64, now time.Time) (limiter.Result, bool) {
	d, ok := c.entries.Get(key)
	if !ok || d.limit != limit || n < d.hits || !now.Before(d.until) {
		return limiter.Result{}, false
	}
	res := d.result
	res.RetryAfter = d.until.Sub(now)
	res.ResetAfter = max(res.ResetAfter-now.Sub(d.at), 0)
	return res, true
}

func (c *DenyCache) Put(key string, limit limiter.Limit, n int64, res limiter.Result, now time.Time) {
	if res.Allowed || res.RetryAfter <= 0 {
		return
	}
	c.entries.Add(key, denial{limit: limit, hits: n, result: res, at: now, until: now.Add(res.RetryAfter)})
}
