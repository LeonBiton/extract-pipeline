package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"extract-pipeline/internal/backoff"
)

const startupTimeout = 2 * time.Minute

// waitFor retries connect with backoff until it succeeds or ctx ends.
func waitFor(ctx context.Context, name string, connect func(context.Context) error) error {
	retry := backoff.Backoff{Initial: 500 * time.Millisecond, Max: 10 * time.Second}
	for {
		err := connect(ctx)
		if err == nil {
			return nil
		}
		wait := retry.Next()
		slog.Warn("waiting for "+name, "err", err, "retry_in", wait.Round(time.Millisecond))
		if !backoff.Sleep(ctx, wait) {
			return fmt.Errorf("%s not ready after startup timeout: %w", name, err)
		}
	}
}
