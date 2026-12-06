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
| Idempotent processing | Jobs are claimed with a conditional `UPDATE` (compare-and-swap in SQL); duplicates are acked and skipped; a crashed worker's job can be re-claimed after a lease timeout |
| Guarded completion | A job is marked `done` only if it is still `processing` |
| Graceful shutdown | Worker stops taking messages on SIGINT/SIGTERM and finishes the current job |
| Tests | Integration tests against real Postgres and RabbitMQ, including concurrent duplicate creates and concurrent claims |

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

The job moves `pending` → `processing` → `done`. The RabbitMQ UI is at http://localhost:15672 (guest/guest).

Tests (need the Docker services running): `go test ./...`

Configuration: `DATABASE_URL`, `RABBITMQ_URL`, `ADDR`, `WORK_DURATION`.

## Design decisions

- **At-least-once + idempotency instead of exactly-once.** Duplicates can come from confirm timeouts, redeliveries and republishing. Both the create path and the worker are idempotent, so duplicates are harmless.
- **201 even if publishing fails.** The job is already committed; the client gets its id. The job stays `pending` until it is republished (see roadmap: reconciler).
- **Unique constraint in the database, not a check in code.** Several API instances can run at once; only the database can coordinate them.

## Roadmap

- [ ] LLM extraction: schema-constrained output, validation, retry with feedback, normalization, content-hash cache
- [ ] Retries with exponential backoff and jitter, dead-letter queue, circuit breaker around the LLM
- [ ] Reconciler that republishes jobs stuck in `pending`, and RabbitMQ reconnect
- [ ] SQS implementation behind a queue interface
- [ ] Prometheus metrics and a load test
