package config_test

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

func TestLoad_ExampleRules(t *testing.T) {
	cfg, err := config.Load("../../config/rules.yaml")
	require.NoError(t, err)
	require.Equal(t, "api", cfg.Domain)
	require.Len(t, cfg.Rules, 5)
}

func TestParse_DecodesRule(t *testing.T) {
	cfg, err := config.Parse([]byte(`
domain: api
rules:
  - name: per-user
    descriptors: {user_id: "*"}
    algorithm: gcra
    rate: 100
    period: 1m30s
    burst: 20
`))
	require.NoError(t, err)

	rule, ok := cfg.Match(config.Descriptor{"user_id": "42"})
	require.True(t, ok)
	require.Equal(t, limiter.Limit{
		Algorithm: limiter.GCRA,
		Rate:      100,
		Period:    90 * time.Second,
		Burst:     20,
	}, rule.Limit())
	require.Equal(t, resilience.FailLocal, rule.OnFailure)
}

func TestParse_FailurePolicy(t *testing.T) {
	cfg, err := config.Load("../../config/rules.yaml")
	require.NoError(t, err)

	cases := map[string]resilience.Policy{
		"per-user":     resilience.FailLocal,
		"per-ip-login": resilience.FailClosed,
		"global":       resilience.FailOpen,
	}
	for name, want := range cases {
		i := slices.IndexFunc(cfg.Rules, func(r config.Rule) bool { return r.Name == name })
		require.NotEqual(t, -1, i, name)
		require.Equal(t, want, cfg.Rules[i].OnFailure, name)
	}
}

func TestMatch_PicksMostSpecificRule(t *testing.T) {
	cfg, err := config.Load("../../config/rules.yaml")
	require.NoError(t, err)

	cases := []struct {
		descriptor config.Descriptor
		want       string
	}{
		{config.Descriptor{"user_id": "42"}, "per-user"},
		{config.Descriptor{"user_id": "vip"}, "vip-user"},
		{config.Descriptor{"remote_address": "10.0.0.1", "path": "/login"}, "per-ip-login"},
		{config.Descriptor{"remote_address": "10.0.0.1", "path": "/orders"}, "per-ip"},
		{config.Descriptor{"remote_address": "10.0.0.1"}, "per-ip"},
		{config.Descriptor{"tenant": "acme", "extra": "ignored"}, "global"},
	}
	for _, tc := range cases {
		rule, ok := cfg.Match(tc.descriptor)
		require.True(t, ok, tc.descriptor)
		require.Equal(t, tc.want, rule.Name, tc.descriptor)
	}
}

func TestMatch_NoRule(t *testing.T) {
	cfg, err := config.Load("../../config/rules.yaml")
	require.NoError(t, err)

	_, ok := cfg.Match(config.Descriptor{"unknown": "x"})
	require.False(t, ok)
	_, ok = cfg.Match(config.Descriptor{"path": "/login"})
	require.False(t, ok)
}

func TestRule_KeyUsesSortedRuleDescriptorsOnly(t *testing.T) {
	cfg, err := config.Load("../../config/rules.yaml")
	require.NoError(t, err)

	d := config.Descriptor{"path": "/login", "remote_address": "10.0.0.1", "user_agent": "curl"}
	rule, ok := cfg.Match(d)
	require.True(t, ok)
	require.Equal(t, "api:per-ip-login:path=/login,remote_address=10.0.0.1", rule.Key(cfg.Domain, d))
}

func TestParse_RejectsInvalidConfig(t *testing.T) {
	cases := map[string]struct {
		yaml string
		want string
	}{
		"unknown field": {`
domain: api
rules:
  - name: r
    descriptors: {user_id: "*"}
    algorithm: gcra
    rat: 10
    period: 1m`, "field rat not found"},
		"missing domain": {`
rules:
  - {name: r, descriptors: {user_id: "*"}, algorithm: gcra, rate: 1, period: 1m}`, "domain"},
		"no rules": {`domain: api`, "at least one rule"},
		"bad name": {`
domain: api
rules:
  - {name: "Bad Name", descriptors: {user_id: "*"}, algorithm: gcra, rate: 1, period: 1m}`, "name must match"},
		"duplicate name": {`
domain: api
rules:
  - {name: r, descriptors: {user_id: "*"}, algorithm: gcra, rate: 1, period: 1m}
  - {name: r, descriptors: {ip: "*"}, algorithm: gcra, rate: 1, period: 1m}`, "duplicate name"},
		"same descriptors": {`
domain: api
rules:
  - {name: a, descriptors: {user_id: "*"}, algorithm: gcra, rate: 1, period: 1m}
  - {name: b, descriptors: {user_id: "*"}, algorithm: gcra, rate: 2, period: 1m}`, `same descriptors as rule "a"`},
		"no descriptors": {`
domain: api
rules:
  - {name: r, algorithm: gcra, rate: 1, period: 1m}`, "at least one descriptor"},
		"unknown algorithm": {`
domain: api
rules:
  - {name: r, descriptors: {user_id: "*"}, algorithm: leaky, rate: 1, period: 1m}`, "unknown algorithm"},
		"zero rate": {`
domain: api
rules:
  - {name: r, descriptors: {user_id: "*"}, algorithm: gcra, period: 1m}`, "rate must be positive"},
		"bad period": {`
domain: api
rules:
  - {name: r, descriptors: {user_id: "*"}, algorithm: gcra, rate: 1, period: soon}`, "decode"},
		"unknown failure policy": {`
domain: api
rules:
  - {name: r, descriptors: {user_id: "*"}, algorithm: gcra, rate: 1, period: 1m, on_failure: maybe}`, "on_failure must be"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := config.Parse([]byte(tc.yaml))
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestParse_ReportsAllErrors(t *testing.T) {
	_, err := config.Parse([]byte(`
domain: api
rules:
  - {name: a, descriptors: {user_id: "*"}, algorithm: nope, rate: 1, period: 1m}
  - {name: b, descriptors: {ip: "*"}, algorithm: gcra, rate: 0, period: 1m}`))
	require.ErrorContains(t, err, `rules[0] "a"`)
	require.ErrorContains(t, err, `rules[1] "b"`)
}
