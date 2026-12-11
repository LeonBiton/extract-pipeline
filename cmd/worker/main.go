package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"extract-pipeline/internal/config"
	"extract-pipeline/internal/jobs"
	"extract-pipeline/internal/queue"
	"extract-pipeline/internal/worker"
)

const defaultWorkDuration = "5s"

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

	// Dependencies may still be starting; one budget covers both.
	startupCtx, cancelStartup := context.WithTimeout(ctx, startupTimeout)
	defer cancelStartup()
	if err := waitFor(startupCtx, "postgres", pool.Ping); err != nil {
		return err
	}
	var conn *amqp.Connection
	err = waitFor(startupCtx, "rabbitmq", func(context.Context) (dialErr error) {
		conn, dialErr = queue.Dial(config.RabbitMQURL())
		return dialErr
	})
	if err != nil {
		return err
	}
	defer conn.Close()

	channel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open rabbitmq channel: %w", err)
	}
	defer channel.Close()

	topology := queue.DefaultTopology()
	if err := topology.Declare(channel); err != nil {
		return err
	}

	// Separate channel: a failed publish must not close the consumer.
	publishChannel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open rabbitmq publish channel: %w", err)
	}
	defer publishChannel.Close()
	publisher, err := queue.NewPublisher(publishChannel, topology.Jobs)
	if err != nil {
		return fmt.Errorf("create publisher: %w", err)
	}

	if err := channel.Qos(1, 0, false); err != nil {
		return fmt.Errorf("set prefetch: %w", err)
	}
	deliveries, err := channel.Consume(topology.Jobs, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}

	store := jobs.NewStore(pool)
	ctx, cancel := context.WithCancel(ctx)

	var background sync.WaitGroup
	background.Add(1)
	go func() {
		defer background.Done()
		r := &reconciler{store: store, publisher: publisher, pendingAge: stuckPendingAge(topology)}
		r.run(ctx)
	}()
	// Runs before the deferred channel and pool closes.
	defer background.Wait()
	defer cancel()

	slog.Info("worker started", "queue", topology.Jobs, "work_duration", workDuration, "max_attempts", worker.MaxAttempts)
	w := worker.New(store, publisher, topology, worker.FakeWork(workDuration))
	return w.Consume(ctx, deliveries)
}
