package redisfn

import _ "embed"

//go:embed ratelimit.lua
var Library string

// Support only fixed window for now
const (
	FixedWindow = "rl_fixed_window"
)
