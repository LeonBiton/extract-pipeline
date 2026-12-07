package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"extract-pipeline/internal/jobs"
	"extract-pipeline/internal/queue"
)

const MaxAttempts = 5

var (
	ErrDeliveriesClosed = errors.New("rabbitmq deliveries channel closed")
	errTooManyAttempts  = errors.New("exceeded max attempts")
)

type Worker struct {
	store     *jobs.Store
	publisher *queue.Publisher
	topology  queue.Topology
	work      WorkFunc
}

func New(store *jobs.Store, publisher *queue.Publisher, topology queue.Topology, work WorkFunc) *Worker {
	return &Worker{store: store, publisher: publisher, topology: topology, work: work}
}

func (w *Worker) Consume(ctx context.Context, deliveries <-chan amqp.Delivery) error {
	for {
		// select picks randomly, so shutdown is checked first.
		if ctx.Err() != nil {
			slog.Info("worker stopped")
			return nil
		}
		select {
		case <-ctx.Done():
		case delivery, ok := <-deliveries:
			if !ok {
				return ErrDeliveriesClosed
			}
			if ctx.Err() == nil {
				w.handle(context.WithoutCancel(ctx), delivery)
			}
		}
	}
}

func (w *Worker) handle(ctx context.Context, delivery amqp.Delivery) {
	id, err := uuid.Parse(string(delivery.Body))
	if err != nil {
		w.deadLetterGarbage(ctx, delivery, err)
		return
	}

	start := time.Now()
	log := slog.With("job_id", id)

	claim := w.store.Claim
	if delivery.Redelivered {
		claim = w.store.ClaimRedelivered
	}
	input, attempt, ok, err := claim(ctx, id)
	if err != nil {
		w.retryAfterInfraError(ctx, log, delivery, id, fmt.Errorf("claim: %w", err))
		return
	}
	if !ok {
		log.Info("skip", "attempt", w.currentAttempt(ctx, id), "duration", time.Since(start))
		settle(log, delivery.Ack(false))
		return
	}

	log = log.With("attempt", attempt)
	// Crashing mid-work never reaches the work error path below.
	if attempt > MaxAttempts {
		w.fail(ctx, log, delivery, id, attempt, start, errTooManyAttempts)
		return
	}
	if delivery.Redelivered {
		log.Warn("reclaimed redelivered job")
	} else {
		log.Info("job claimed")
	}

	result, err := w.work(ctx, input)
	if err != nil {
		if IsPermanent(err) || attempt >= MaxAttempts {
			w.fail(ctx, log, delivery, id, attempt, start, err)
		} else {
			w.retry(ctx, log, delivery, id, attempt, start, err)
		}
		return
	}

	owned, err := w.store.Complete(ctx, id, attempt, result)
	if err != nil {
		w.retryAfterInfraError(ctx, log, delivery, id, fmt.Errorf("complete: %w", err))
		return
	}
	if !owned {
		lostOwnership(log, delivery, start)
		return
	}
	log.Info("job done", "duration", time.Since(start))
	settle(log, delivery.Ack(false))
}

func (w *Worker) retry(ctx context.Context, log *slog.Logger, delivery amqp.Delivery, id uuid.UUID, attempt int, start time.Time, workErr error) {
	owned, err := w.store.Retry(ctx, id, attempt, workErr.Error())
	if err != nil {
		w.retryAfterInfraError(ctx, log, delivery, id, fmt.Errorf("retry: %w", err))
		return
	}
	if !owned {
		lostOwnership(log, delivery, start)
		return
	}

	retryQueue := w.topology.RetryQueue(attempt)
	if err := w.publishID(ctx, retryQueue, id); err != nil {
		log.Error("publish retry failed, reconciler will pick the job up", "queue", retryQueue, "err", err)
	} else {
		log.Warn("job failed, will retry", "queue", retryQueue, "duration", time.Since(start), "err", workErr)
	}
	settle(log, delivery.Ack(false))
}

func (w *Worker) fail(ctx context.Context, log *slog.Logger, delivery amqp.Delivery, id uuid.UUID, attempt int, start time.Time, failErr error) {
	owned, err := w.store.Fail(ctx, id, attempt, failErr.Error())
	if err != nil {
		w.retryAfterInfraError(ctx, log, delivery, id, fmt.Errorf("fail: %w", err))
		return
	}
	if !owned {
		lostOwnership(log, delivery, start)
		return
	}

	if err := w.publishID(ctx, w.topology.DeadLetter, id); err != nil {
		log.Error("publish to dead-letter queue failed, job is still marked failed", "err", err)
	}
	log.Error("job failed permanently", "permanent", IsPermanent(failErr), "duration", time.Since(start), "err", failErr)
	settle(log, delivery.Ack(false))
}

// Infrastructure errors aren't the job's fault, so no attempt is spent here.
func (w *Worker) retryAfterInfraError(ctx context.Context, log *slog.Logger, delivery amqp.Delivery, id uuid.UUID, infraErr error) {
	retryQueue := w.topology.ShortestRetryQueue()
	if err := w.publishID(ctx, retryQueue, id); err != nil {
		log.Error("infrastructure error and retry publish failed, requeueing", "err", infraErr, "publish_err", err)
		settle(log, delivery.Nack(false, true))
		return
	}
	log.Error("infrastructure error, retrying later", "queue", retryQueue, "err", infraErr)
	settle(log, delivery.Ack(false))
}

func (w *Worker) deadLetterGarbage(ctx context.Context, delivery amqp.Delivery, parseErr error) {
	log := slog.With("body", string(delivery.Body))
	if err := w.publisher.Publish(ctx, w.topology.DeadLetter, delivery.Body); err != nil {
		log.Error("invalid message dropped, dead-letter publish failed", "err", parseErr, "publish_err", err)
		settle(log, delivery.Nack(false, false))
		return
	}
	log.Error("invalid message moved to dead-letter queue", "err", parseErr)
	settle(log, delivery.Ack(false))
}

func (w *Worker) publishID(ctx context.Context, queueName string, id uuid.UUID) error {
	return w.publisher.Publish(ctx, queueName, []byte(id.String()))
}

// Only for the skip log, so a failed read is harmless.
func (w *Worker) currentAttempt(ctx context.Context, id uuid.UUID) int {
	job, err := w.store.Get(ctx, id)
	if err != nil {
		slog.Warn("read attempt", "job_id", id, "err", err)
		return 0
	}
	return job.Attempts
}

func lostOwnership(log *slog.Logger, delivery amqp.Delivery, start time.Time) {
	log.Warn("lost ownership, result discarded", "duration", time.Since(start))
	settle(log, delivery.Ack(false))
}

func settle(log *slog.Logger, err error) {
	if err != nil {
		log.Error("ack or nack failed", "err", err)
	}
}
