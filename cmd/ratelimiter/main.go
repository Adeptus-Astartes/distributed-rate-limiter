package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redisx"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

const logPrefix = "[ratelimiter] "

var version = "dev"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	os.Exit(run())
}

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info(logPrefix+"starting", "version", version)

	addrs := strings.Split(envOr("REDIS_ADDRS", "localhost:6379"), ",")
	connectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	client, err := redisx.New(connectCtx, redisx.Config{
		Addrs:       addrs,
		DialTimeout: 2 * time.Second,
	})
	cancel()
	if err != nil {
		slog.Error(logPrefix+"redis connection failed", "addrs", addrs, "err", err)
		return 1
	}
	defer client.Close()
	slog.Info(logPrefix+"redis connected", "addrs", addrs)

	if _, err := limiter.NewRedis(ctx, client); err != nil {
		slog.Error(logPrefix+"loading redis functions failed", "err", err)
		return 1
	}
	slog.Info(logPrefix + "redis functions loaded")

	<-ctx.Done()
	slog.Info(logPrefix + "exit")
	return 0
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
