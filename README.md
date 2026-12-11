# extract-pipeline

An asynchronous job pipeline in Go: clients submit free text, workers process it in the background, and every job is guaranteed to finish or be retried, never silently lost.

The end goal is LLM-based extraction (free text in, validated structured JSON out). Today the worker runs a placeholder step; the delivery guarantees around it are the core of the project.

## Architecture

```
① API ──INSERT job (pending)──────────────► Postgres   (source of truth)
② API ──publish job id──► RabbitMQ
③                          RabbitMQ ──deliver──► Worker
④                                                Worker ──claim / complete──► Postgres
⑤                                                Worker ──ack──► RabbitMQ
```

- **Postgres is the source of truth** for job state. The queue only carries the job id, so a lost message never loses data.
- **RabbitMQ delivers work** to workers: durable queue, persistent messages, publisher confirms, manual acks.
- **API and worker are separate processes**, so each scales and fails independently.

## What's implemented

| Area | Details |
| --- | --- |
| Idempotent create | `POST /jobs` hashes the normalized text; `INSERT ... ON CONFLICT DO NOTHING RETURNING` returns 201 for a new job and 200 for a duplicate, race-free under concurrent requests |
| Strict input | Body size cap (413), unknown fields and trailing data rejected (400) |
| Reliable publish | Durable queue, persistent messages, publisher confirms; the confirm is awaited outside the channel lock so slow broker acks don't serialize requests |
| Worker | Manual ack, prefetch 1, ack only after the result is saved |
| Idempotent processing | Jobs are claimed with a conditional `UPDATE` (compare-and-swap in SQL); duplicates are acked and skipped; a redelivered message (previous holder died) reclaims immediately, otherwise after a 5-minute lease |
| Fencing token | Each claim increments `attempts` and returns it; `Complete`, `Retry` and `Fail` only write if that number still matches, so a zombie worker can't overwrite the current owner |
| Retries with backoff and jitter | Temporary errors go to delay queues (5s, 30s, 2m tiers, each with 80/100/120% TTL variants picked at random) that dead-letter back into `jobs` |
| Max attempts and dead-letter queue | Permanent errors, or the 5th failed attempt, mark the job `failed` and publish its id to `jobs.dlq`; unparseable messages go there too |
| Infrastructure errors | A database error during claim or completion sends the message to the shortest retry tier instead of requeueing in a hot loop |
| Reconciler | Every minute, republishes jobs stuck in `pending` or past their lease; a Postgres advisory lock lets only one worker process run it |
| RabbitMQ reconnect (API) | The API watches the connection and channel and redials with exponential backoff and full jitter (500ms to 30s), then redeclares the queue and re-enables confirms. While disconnected, publishing fails immediately and the request still gets 201 |
| Startup retry (worker) | The worker waits up to 2 minutes for Postgres and RabbitMQ at startup instead of exiting |
| Graceful shutdown | Worker stops taking messages on SIGINT/SIGTERM and finishes the current job |
| Tests | Integration tests against real Postgres and RabbitMQ, including concurrent duplicate creates and claims, fencing, the reconciler lock, and a full retry-to-dead-letter run on millisecond retry tiers |

## Run it

Requirements: Go 1.23+, Docker.

```bash
docker compose up -d
go run ./cmd/api      # terminal 1, listens on :8080
go run ./cmd/worker   # terminal 2
```

```bash
curl -i -X POST localhost:8080/jobs -H "Content-Type: application/json" -d '{"text":"invoice 4471 from ACME Ltd"}'
curl localhost:8080/jobs/<id>
```

The job moves `pending` → `processing` → `done`. Put `#fail` in the text to see retries (it ends `failed` after 5 attempts) or `#poison` for a permanent failure. The RabbitMQ UI is at http://localhost:15672 (guest/guest).

Tests (need the Docker services running): `go test ./...`

Configuration: `DATABASE_URL`, `RABBITMQ_URL`, `ADDR`, `WORK_DURATION`.

## Failure handling

| What fails | What happens |
| --- | --- |
| RabbitMQ down or restarting, API side | The API keeps serving. `POST /jobs` saves the job and returns 201; the publish fails fast and is logged. The API reconnects in the background, and the reconciler republishes jobs created meanwhile |
| RabbitMQ down, worker side | The worker notices within a few heartbeats (5s), exits with an error, and must be restarted by a supervisor (see below). Unacked messages go back to the queue; their jobs are reclaimed on redelivery |
| Postgres or RabbitMQ not ready at worker startup | The worker retries with backoff for up to 2 minutes, then exits |
| Postgres error while processing | The message goes to the shortest retry tier; the attempt isn't counted |
| Worker crashes mid-job | The message is redelivered and reclaimed at once; if it was lost, the reconciler republishes the job after the 5-minute lease |

### Running the worker under a supervisor

The worker deliberately exits when it loses RabbitMQ: a fresh process is simpler and safer than rebuilding consumers in place. Run it under anything that restarts it, for example in Docker Compose:

```yaml
  worker:
    build: .
    command: /app/worker
    restart: unless-stopped
    depends_on: [postgres, rabbitmq]
```

or `Restart=always` in systemd, or a Kubernetes Deployment. `depends_on` only orders startup; the worker's own startup retry covers dependencies that are still booting.

## Design decisions

- **At-least-once + idempotency instead of exactly-once.** Duplicates can come from confirm timeouts, redeliveries and republishing. Both the create path and the worker are idempotent, so duplicates are harmless.
- **201 even if publishing fails.** The job is already committed; the client gets its id, and the reconciler republishes it.
- **Delay queues instead of sleeping in the worker.** A retry costs no worker time, survives a worker restart, and keeps per-queue TTL so messages expire in order (RabbitMQ only expires messages at the head of a queue).
- **Postgres decides, RabbitMQ only nudges.** Every state change is a fenced `UPDATE`; a message is just a reminder to look at a job, so losing or duplicating one is recoverable.
- **Reconnect in the API, let it crash in the worker.** The API must stay up for clients, and a missed publish is recovered by the reconciler. The worker has consumers and in-flight acks bound to the old channel; restarting the process is the simplest correct recovery.
- **Unique constraint in the database, not a check in code.** Several API instances can run at once; only the database can coordinate them.

## Roadmap

- [ ] LLM extraction: schema-constrained output, validation, retry with feedback, normalization, content-hash cache
- [x] Reconciler that republishes stuck jobs, with a single-runner advisory lock
- [x] Fencing tokens so zombie workers can't overwrite results
- [x] Retries with backoff and jitter, max attempts, dead-letter queue
- [ ] Endpoint or CLI to inspect and replay `jobs.dlq`
- [ ] Circuit breaker around the LLM
- [x] RabbitMQ reconnect in the API; worker restarts under a supervisor and retries dependencies at startup
- [ ] Postgres outage handling in the API (today requests fail with 500 until it's back)
- [ ] SQS implementation behind a queue interface
- [ ] Prometheus metrics and a load test
