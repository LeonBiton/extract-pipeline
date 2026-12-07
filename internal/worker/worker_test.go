package worker

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"extract-pipeline/internal/jobs"
	"extract-pipeline/internal/queue"
)

type harness struct {
	t         *testing.T
	pool      *pgxpool.Pool
	store     *jobs.Store
	channel   *amqp.Channel
	publisher *queue.Publisher
	topology  queue.Topology
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// Runs a real worker on uniquely named queues with millisecond retry tiers.
func startWorker(t *testing.T) *harness {
	t.Helper()
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, envOr("DATABASE_URL", "postgres://pipeline:pipeline@localhost:5432/pipeline"))
	if err == nil {
		err = pool.Ping(ctx)
	}
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	t.Cleanup(pool.Close)

	conn, err := amqp.Dial(envOr("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"))
	if err != nil {
		t.Skipf("rabbitmq not available: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	h := &harness{t: t, pool: pool, store: jobs.NewStore(pool)}
	h.topology = queue.Topology{
		Jobs:       "test-jobs-" + uuid.NewString(),
		RetryTiers: []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 60 * time.Millisecond},
	}
	h.topology.DeadLetter = h.topology.Jobs + ".dlq"

	if h.channel, err = conn.Channel(); err != nil {
		t.Fatal(err)
	}
	if err := h.topology.Declare(h.channel); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, name := range h.topology.Queues() {
			h.channel.QueueDelete(name, false, false, false)
		}
	})

	publishChannel, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if h.publisher, err = queue.NewPublisher(publishChannel, h.topology.Jobs); err != nil {
		t.Fatal(err)
	}

	consumeChannel, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := consumeChannel.Qos(1, 0, false); err != nil {
		t.Fatal(err)
	}
	deliveries, err := consumeChannel.Consume(h.topology.Jobs, "", false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}

	workerCtx, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	running.Add(1)
	go func() {
		defer running.Done()
		New(h.store, h.publisher, h.topology, FakeWork(0)).Consume(workerCtx, deliveries)
	}()
	t.Cleanup(func() {
		stop()
		running.Wait()
	})
	return h
}

func (h *harness) submit(text string) uuid.UUID {
	h.t.Helper()
	ctx := context.Background()
	ref, _, err := h.store.CreateOrGet(ctx, jobs.NormalizeText(text))
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() {
		h.pool.Exec(context.Background(), `DELETE FROM jobs WHERE id = $1`, ref.ID)
	})
	if err := h.publisher.PublishJob(ctx, ref.ID); err != nil {
		h.t.Fatal(err)
	}
	return ref.ID
}

func (h *harness) waitForFinalStatus(id uuid.UUID) jobs.Job {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		job, err := h.store.Get(context.Background(), id)
		if err != nil {
			h.t.Fatal(err)
		}
		if job.Status == jobs.StatusDone || job.Status == jobs.StatusFailed {
			return job
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.t.Fatalf("job %s did not finish", id)
	return jobs.Job{}
}

func (h *harness) deadLetters() []string {
	h.t.Helper()
	var bodies []string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		message, ok, err := h.channel.Get(h.topology.DeadLetter, true)
		if err != nil {
			h.t.Fatal(err)
		}
		if ok {
			bodies = append(bodies, string(message.Body))
			continue
		}
		if len(bodies) > 0 {
			return bodies
		}
		time.Sleep(20 * time.Millisecond)
	}
	return bodies
}

func TestTemporaryFailureRetriesUntilMaxAttemptsThenDeadLetters(t *testing.T) {
	h := startWorker(t)
	id := h.submit("invoice " + uuid.NewString() + " #fail")

	job := h.waitForFinalStatus(id)
	if job.Status != jobs.StatusFailed || job.Attempts != MaxAttempts {
		t.Fatalf("status = %s, attempts = %d; want failed, %d", job.Status, job.Attempts, MaxAttempts)
	}
	if job.Error == nil || *job.Error != errFakeTemporary.Error() {
		t.Errorf("error = %v", job.Error)
	}
	if got := h.deadLetters(); len(got) != 1 || got[0] != id.String() {
		t.Errorf("dead letters = %v, want [%s]", got, id)
	}
}

func TestPermanentFailureDeadLettersWithoutRetry(t *testing.T) {
	h := startWorker(t)
	id := h.submit("invoice " + uuid.NewString() + " #poison")

	job := h.waitForFinalStatus(id)
	if job.Status != jobs.StatusFailed || job.Attempts != 1 {
		t.Fatalf("status = %s, attempts = %d; want failed, 1", job.Status, job.Attempts)
	}
	if got := h.deadLetters(); len(got) != 1 || got[0] != id.String() {
		t.Errorf("dead letters = %v, want [%s]", got, id)
	}
}

func TestSuccessfulJobIsNotDeadLettered(t *testing.T) {
	h := startWorker(t)
	id := h.submit("invoice " + uuid.NewString())

	job := h.waitForFinalStatus(id)
	if job.Status != jobs.StatusDone || job.Attempts != 1 || job.Error != nil {
		t.Fatalf("got %+v", job)
	}
	if got := h.deadLetters(); len(got) != 0 {
		t.Errorf("dead letters = %v, want none", got)
	}
}

func TestGarbageMessageMovesToDeadLetterQueue(t *testing.T) {
	h := startWorker(t)
	if err := h.publisher.Publish(context.Background(), h.topology.Jobs, []byte("not-a-uuid")); err != nil {
		t.Fatal(err)
	}
	if got := h.deadLetters(); len(got) != 1 || got[0] != "not-a-uuid" {
		t.Errorf("dead letters = %v, want [not-a-uuid]", got)
	}
}
