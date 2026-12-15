package redisfn

import _ "embed"

//go:embed ratelimit.lua
var Library string

const (
	FixedWindow = "rl_fixed_window"
	TokenBucket = "rl_token_bucket"
	GCRA        = "rl_gcra"
	SlidingWindowLog     = "rl_sliding_window_log"
)
