package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redisx"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/server"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/telemetry"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

const logPrefix = "[ratelimiter] "

var version = "dev"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		if err := healthcheck(envOr("HTTP_ADDR", ":8080")); err != nil {
			slog.Error(logPrefix+"healthcheck failed", "err", err)
			os.Exit(1)
		}
		return
	}

	os.Exit(run())
}

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info(logPrefix+"starting", "version", version)

	if endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"); endpoint != "" {
		shutdown, err := telemetry.Setup(ctx, "ratelimiter", version)
		if err != nil {
			slog.Error(logPrefix+"telemetry setup failed", "err", err)
			return 1
		}
		defer func() {
			flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := shutdown(flushCtx); err != nil {
				slog.Warn(logPrefix+"telemetry flush failed", "err", err)
			}
		}()
		slog.Info(logPrefix+"telemetry enabled", "endpoint", endpoint)
	}

	configPath := envOr("CONFIG_PATH", "config/rules.yaml")
	rules, err := config.NewStore(configPath)
	if err != nil {
		slog.Error(logPrefix+"loading config failed", "path", configPath, "err", err)
		return 1
	}
	cfg := rules.Current()
	slog.Info(logPrefix+"config loaded", "path", configPath, "domain", cfg.Domain, "rules", len(cfg.Rules))
	go func() {
		if err := rules.Watch(ctx); err != nil {
			slog.Error(logPrefix+"config watcher stopped", "err", err)
		}
	}()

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

	lim, err := limiter.NewRedis(ctx, client)
	if err != nil {
		slog.Error(logPrefix+"loading redis functions failed", "err", err)
		return 1
	}
	slog.Info(logPrefix + "redis functions loaded")

	httpAddr := envOr("HTTP_ADDR", ":8080")
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", httpAddr)
	if err != nil {
		slog.Error(logPrefix+"listen failed", "addr", httpAddr, "err", err)
		return 1
	}
	srv, err := server.New(rules, resilience.New(lim))
	if err != nil {
		slog.Error(logPrefix+"server setup failed", "err", err)
		return 1
	}
	if err := srv.Serve(ctx, ln); err != nil {
		slog.Error(logPrefix+"server failed", "err", err)
		return 1
	}

	slog.Info(logPrefix + "exit")
	return 0
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
