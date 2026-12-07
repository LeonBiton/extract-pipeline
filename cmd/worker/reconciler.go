package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"extract-pipeline/internal/jobs"
	"extract-pipeline/internal/queue"
)

const (
	reconcileInterval = time.Minute
	reconcileBatch    = 1000
)

// A job waiting in a retry queue is 'pending' but not stuck.
func stuckPendingAge(topology queue.Topology) time.Duration {
	return topology.MaxRetryDelay() + time.Minute
}

type reconciler struct {
	store      *jobs.Store
	publisher  *queue.Publisher
	pendingAge time.Duration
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
	result, err := r.store.Reconcile(ctx, r.pendingAge, reconcileBatch, r.republish)
	switch {
	case err != nil && ctx.Err() == nil:
		slog.Error("reconciler: run failed", "err", err)
	case result.Skipped:
		slog.Info("reconciler: another worker is reconciling, skipping")
	case result.Found > 0:
		slog.Info("reconciler: republished stuck jobs", "republished", result.Republished, "found", result.Found)
	}
}

func (r *reconciler) republish(ctx context.Context, id uuid.UUID) error {
	err := r.publisher.PublishJob(ctx, id)
	if err != nil {
		slog.Error("reconciler: republish", "job_id", id, "err", err)
	}
	return err
}
