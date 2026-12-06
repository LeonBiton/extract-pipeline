package main

import (
	"context"
	"log/slog"
	"time"

	"extract-pipeline/internal/jobs"
	"extract-pipeline/internal/queue"
)

const (
	reconcileInterval = time.Minute
	stuckPendingAge   = 2 * time.Minute
	reconcileBatch    = 1000
)

type reconciler struct {
	store     *jobs.Store
	publisher *queue.Publisher
}

func (r *reconciler) run(ctx context.Context) {
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	for {
		r.republishStuck(ctx)
		select {
		case <-ctx.Done():
			slog.Info("reconciler stopped")
			return
		case <-ticker.C:
		}
	}
}

func (r *reconciler) republishStuck(ctx context.Context) {
	ids, err := r.store.FindStuck(ctx, stuckPendingAge, reconcileBatch)
	if err != nil {
		if ctx.Err() == nil {
			slog.Error("reconciler: find stuck jobs", "err", err)
		}
		return
	}

	republished := 0
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		if err := r.publisher.PublishJob(ctx, id); err != nil {
			slog.Error("reconciler: republish", "job_id", id, "err", err)
			continue
		}
		republished++
	}
	if len(ids) > 0 {
		slog.Info("reconciler: republished stuck jobs", "republished", republished, "found", len(ids))
	}
}
