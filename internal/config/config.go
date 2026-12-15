package config

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

const logPrefix = "[config] "

const Wildcard = "*"

var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

type Config struct {
	Domain string `yaml:"domain"`
	Rules  []Rule `yaml:"rules"`
}

type Rule struct {
	Name        string            `yaml:"name"`
	Descriptors map[string]string `yaml:"descriptors"`
	Algorithm   limiter.Algorithm `yaml:"algorithm"`
	Rate        int64             `yaml:"rate"`
	Period      time.Duration     `yaml:"period"`
	Burst       int64             `yaml:"burst"`
	OnFailure   resilience.Policy `yaml:"on_failure"`
}

type Descriptor map[string]string

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf(logPrefix+"read %s: %w", path, err)
	}
	return Parse(data)
}

func Parse(data []byte) (*Config, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf(logPrefix+"decode: %w", err)
	}
	for i := range cfg.Rules {
		if cfg.Rules[i].OnFailure == "" {
			cfg.Rules[i].OnFailure = resilience.FailLocal
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	slices.SortStableFunc(cfg.Rules, func(a, b Rule) int {
		return cmp.Or(
			cmp.Compare(b.exactCount(), a.exactCount()),
			cmp.Compare(len(b.Descriptors), len(a.Descriptors)),
		)
	})
	return &cfg, nil
}

func (c *Config) Match(d Descriptor) (*Rule, bool) {
	for i := range c.Rules {
		if c.Rules[i].matches(d) {
			return &c.Rules[i], true
		}
	}
	return nil, false
}

func (r *Rule) Limit() limiter.Limit {
	return limiter.Limit{
		Algorithm: r.Algorithm,
		Rate:      r.Rate,
		Period:    r.Period,
		Burst:     r.Burst,
	}
}

func (r *Rule) Key(domain string, d Descriptor) string {
	keys := slices.Sorted(maps.Keys(r.Descriptors))
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+d[k])
	}
	return domain + ":" + r.Name + ":" + strings.Join(parts, ",")
}

func (r *Rule) matches(d Descriptor) bool {
	for k, want := range r.Descriptors {
		got, ok := d[k]
		if !ok || (want != Wildcard && want != got) {
			return false
		}
	}
	return true
}

func (r *Rule) exactCount() int {
	n := 0
	for _, v := range r.Descriptors {
		if v != Wildcard {
			n++
		}
	}
	return n
}

func (r *Rule) signature() string {
	keys := slices.Sorted(maps.Keys(r.Descriptors))
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+r.Descriptors[k])
	}
	return strings.Join(parts, ",")
}

func (c *Config) validate() error {
	var errs []error
	if !namePattern.MatchString(c.Domain) {
		errs = append(errs, fmt.Errorf("domain %q must match %s", c.Domain, namePattern))
	}
	if len(c.Rules) == 0 {
		errs = append(errs, errors.New("at least one rule is required"))
	}

	names := map[string]bool{}
	signatures := map[string]string{}
	for i, r := range c.Rules {
		where := fmt.Sprintf("rules[%d] %q", i, r.Name)
		if !namePattern.MatchString(r.Name) {
			errs = append(errs, fmt.Errorf("%s: name must match %s", where, namePattern))
		}
		if names[r.Name] {
			errs = append(errs, fmt.Errorf("%s: duplicate name", where))
		}
		names[r.Name] = true

		if len(r.Descriptors) == 0 {
			errs = append(errs, fmt.Errorf("%s: at least one descriptor is required", where))
		}
		for k, v := range r.Descriptors {
			if k == "" || v == "" {
				errs = append(errs, fmt.Errorf("%s: descriptor keys and values must not be empty", where))
			}
		}
		if other, ok := signatures[r.signature()]; ok {
			errs = append(errs, fmt.Errorf("%s: same descriptors as rule %q", where, other))
		}
		signatures[r.signature()] = r.Name

		if err := r.Limit().Validate(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", where, err))
		}
		if !r.OnFailure.Valid() {
			errs = append(errs, fmt.Errorf("%s: on_failure must be open, closed or local, got %q", where, r.OnFailure))
		}
	}

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf(logPrefix+"invalid config:\n%w", err)
	}
	return nil
}
