package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"connectrpc.com/grpchealth"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/gen/ratelimiter/v1/ratelimiterv1connect"
)

const shutdownTimeout = 10 * time.Second

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	srv := &http.Server{
		Handler:           s.Handler(),
		Protocols:         protocols,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	slog.Info(logPrefix+"listening", "addr", ln.Addr().String())

	select {
	case err := <-errCh:
		return fmt.Errorf(logPrefix+"serve: %w", err)
	case <-ctx.Done():
	}

	s.health.SetStatus("", grpchealth.StatusNotServing)
	s.health.SetStatus(ratelimiterv1connect.RateLimitServiceName, grpchealth.StatusNotServing)
	s.health.SetStatus(envoyServiceName, grpchealth.StatusNotServing)
	slog.Info(logPrefix + "shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf(logPrefix+"shutdown: %w", err)
	}
	if err := <-errCh; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf(logPrefix+"serve: %w", err)
	}
	return nil
}
