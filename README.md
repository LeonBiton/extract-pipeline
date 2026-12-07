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

## Design decisions

- **At-least-once + idempotency instead of exactly-once.** Duplicates can come from confirm timeouts, redeliveries and republishing. Both the create path and the worker are idempotent, so duplicates are harmless.
- **201 even if publishing fails.** The job is already committed; the client gets its id, and the reconciler republishes it.
- **Delay queues instead of sleeping in the worker.** A retry costs no worker time, survives a worker restart, and keeps per-queue TTL so messages expire in order (RabbitMQ only expires messages at the head of a queue).
- **Postgres decides, RabbitMQ only nudges.** Every state change is a fenced `UPDATE`; a message is just a reminder to look at a job, so losing or duplicating one is recoverable.
- **Unique constraint in the database, not a check in code.** Several API instances can run at once; only the database can coordinate them.

## Roadmap

- [ ] LLM extraction: schema-constrained output, validation, retry with feedback, normalization, content-hash cache
- [x] Reconciler that republishes stuck jobs, with a single-runner advisory lock
- [x] Fencing tokens so zombie workers can't overwrite results
- [x] Retries with backoff and jitter, max attempts, dead-letter queue
- [ ] Endpoint or CLI to inspect and replay `jobs.dlq`
- [ ] Circuit breaker around the LLM
- [ ] RabbitMQ reconnect (today the worker exits and must be restarted)
- [ ] SQS implementation behind a queue interface
- [ ] Prometheus metrics and a load test
