package redisx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/redis/rueidis"
	"github.com/redis/rueidis/rueidisotel"
)

const logPrefix = "[redisx] "

type Config struct {
	Addrs        []string
	Username     string
	Password     string
	DialTimeout  time.Duration
	WriteTimeout time.Duration
	DisableCache bool
}

func New(ctx context.Context, cfg Config) (rueidis.Client, error) {
	if len(cfg.Addrs) == 0 {
		return nil, errors.New(logPrefix + "at least one address is required")
	}

	client, err := rueidisotel.NewClient(rueidis.ClientOption{
		InitAddress:      cfg.Addrs,
		Username:         cfg.Username,
		Password:         cfg.Password,
		Dialer:           net.Dialer{Timeout: cfg.DialTimeout},
		ConnWriteTimeout: cfg.WriteTimeout,
		DisableCache:     cfg.DisableCache,
	})
	if err != nil {
		return nil, fmt.Errorf(logPrefix+"create client: %w", err)
	}

	if err := Ping(ctx, client); err != nil {
		client.Close()
		return nil, err
	}
	return client, nil
}

func Ping(ctx context.Context, client rueidis.Client) error {
	if err := client.Do(ctx, client.B().Ping().Build()).Error(); err != nil {
		return fmt.Errorf(logPrefix+"ping: %w", err)
	}
	return nil
}
