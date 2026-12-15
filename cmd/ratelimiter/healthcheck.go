package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"
)

func healthcheck(httpAddr string) error {
	host, port, err := net.SplitHostPort(httpAddr)
	if err != nil {
		return fmt.Errorf(logPrefix+"healthcheck address %q: %w", httpAddr, err)
	}
	if host == "" {
		host = "localhost"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	url := "http://" + net.JoinHostPort(host, port) + "/grpc.health.v1.Health/Check"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader("{}"))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	var body struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return fmt.Errorf(logPrefix+"healthcheck response: %w", err)
	}
	serving := body.Status == "SERVING" || body.Status == "SERVING_STATUS_SERVING"
	if resp.StatusCode != http.StatusOK || !serving {
		return fmt.Errorf(logPrefix+"not serving: http %d, status %q", resp.StatusCode, body.Status)
	}
	return nil
}
