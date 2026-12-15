package server

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

func setRateLimitHeaders(h http.Header, rule *config.Rule, res limiter.Result) {
	reset := ceilSeconds(res.ResetAfter)

	h.Set("X-RateLimit-Limit", strconv.FormatInt(res.Limit, 10))
	h.Set("X-RateLimit-Remaining", strconv.FormatInt(res.Remaining, 10))
	h.Set("X-RateLimit-Reset", strconv.FormatInt(reset, 10))

	h.Set("RateLimit-Policy", fmt.Sprintf("%q;q=%d;w=%d", rule.Name, res.Limit, ceilSeconds(rule.Period)))
	h.Set("RateLimit", fmt.Sprintf("%q;r=%d;t=%d", rule.Name, res.Remaining, reset))

	if !res.Allowed {
		h.Set("Retry-After", strconv.FormatInt(ceilSeconds(res.RetryAfter), 10))
	}
}

func ceilSeconds(d time.Duration) int64 {
	return int64(math.Ceil(d.Seconds()))
}
