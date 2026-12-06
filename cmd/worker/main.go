package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"extract-pipeline/internal/config"
	"extract-pipeline/internal/jobs"
	"extract-pipeline/internal/queue"
)

const defaultWorkDuration = "5s"

var errDeliveriesClosed = errors.New("rabbitmq deliveries channel closed")

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// A second Ctrl+C force-quits.
	context.AfterFunc(ctx, stop)

	workDuration, err := time.ParseDuration(config.EnvOrDefault("WORK_DURATION", defaultWorkDuration))
	if err != nil {
		return fmt.Errorf("parse WORK_DURATION: %w", err)
	}

	pool, err := pgxpool.New(ctx, config.DatabaseURL())
	if err != nil {
		return fmt.Errorf("create postgres pool: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("connect to postgres: %w", err)
	}

	conn, err := amqp.Dial(config.RabbitMQURL())
	if err != nil {
		return fmt.Errorf("connect to rabbitmq: %w", err)
	}
	defer conn.Close()

	channel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open rabbitmq channel: %w", err)
	}
	defer channel.Close()

	if err := queue.Declare(channel, queue.JobsQueue); err != nil {
		return err
	}

	// Separate channel: a failed publish must not close the consumer.
	publishChannel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open rabbitmq publish channel: %w", err)
	}
	defer publishChannel.Close()
	publisher, err := queue.NewPublisher(publishChannel, queue.JobsQueue)
	if err != nil {
		return fmt.Errorf("create publisher: %w", err)
	}

	if err := channel.Qos(1, 0, false); err != nil {
		return fmt.Errorf("set prefetch: %w", err)
	}
	deliveries, err := channel.Consume(queue.JobsQueue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}

	store := jobs.NewStore(pool)
	ctx, cancel := context.WithCancel(ctx)

	var background sync.WaitGroup
	background.Add(1)
	go func() {
		defer background.Done()
		r := &reconciler{store: store, publisher: publisher}
		r.run(ctx)
	}()
	// Runs before the deferred channel and pool closes.
	defer background.Wait()
	defer cancel()

	slog.Info("worker started", "queue", queue.JobsQueue, "work_duration", workDuration)
	w := &worker{store: store, workDuration: workDuration}
	return w.consume(ctx, deliveries)
}

type worker struct {
	store        *jobs.Store
	workDuration time.Duration
}

func (w *worker) consume(ctx context.Context, deliveries <-chan amqp.Delivery) error {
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
				return errDeliveriesClosed
			}
			if ctx.Err() == nil {
				w.handle(context.WithoutCancel(ctx), delivery)
			}
		}
	}
}

func (w *worker) handle(ctx context.Context, delivery amqp.Delivery) {
	id, err := uuid.Parse(string(delivery.Body))
	if err != nil {
		slog.Error("discard invalid message", "body", string(delivery.Body), "err", err)
		settle(slog.Default(), delivery.Nack(false, false))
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
		log.Error("claim failed, requeueing", "duration", time.Since(start), "err", err)
		settle(log, delivery.Nack(false, true))
		return
	}
	if !ok {
		log.Info("skip", "attempt", w.attempt(ctx, id), "duration", time.Since(start))
		settle(log, delivery.Ack(false))
		return
	}

	log = log.With("attempt", attempt)
	if delivery.Redelivered {
		log.Warn("reclaimed redelivered job")
	} else {
		log.Info("job claimed")
	}

	result, err := w.work(input)
	owned := false
	if err == nil {
		owned, err = w.store.Complete(ctx, id, attempt, result)
	}
	if err != nil {
		log.Error("complete failed, requeueing", "duration", time.Since(start), "err", err)
		settle(log, delivery.Nack(false, true))
		return
	}
	if !owned {
		log.Warn("lost ownership, result discarded", "duration", time.Since(start))
		settle(log, delivery.Ack(false))
		return
	}
	log.Info("job done", "duration", time.Since(start))
	settle(log, delivery.Ack(false))
}

func (w *worker) work(input string) (json.RawMessage, error) {
	time.Sleep(w.workDuration)
	return json.Marshal(map[string]string{"echo": input})
}

// Only for the skip log, so a failed read is harmless.
func (w *worker) attempt(ctx context.Context, id uuid.UUID) int {
	job, err := w.store.Get(ctx, id)
	if err != nil {
		slog.Warn("read attempt", "job_id", id, "err", err)
		return 0
	}
	return job.Attempts
}

func settle(log *slog.Logger, err error) {
	if err != nil {
		log.Error("ack or nack failed", "err", err)
	}
}
