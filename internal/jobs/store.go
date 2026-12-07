package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// A processing job older than this may be claimed again.
const claimLease = 5 * time.Minute

var ErrNotFound = errors.New("job not found")

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// CreateOrGet expects normalized text; created is false for duplicates.
func (s *Store) CreateOrGet(ctx context.Context, normalizedText string) (ref JobRef, created bool, err error) {
	hash := contentHash(normalizedText)

	err = s.pool.QueryRow(ctx, `
		INSERT INTO jobs (id, content_hash, input)
		VALUES ($1, $2, $3)
		ON CONFLICT (content_hash) DO NOTHING
		RETURNING id, status`,
		uuid.New(), hash, normalizedText,
	).Scan(&ref.ID, &ref.Status)
	if err == nil {
		return ref, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return JobRef{}, false, err
	}

	err = s.pool.QueryRow(ctx,
		`SELECT id, status FROM jobs WHERE content_hash = $1`, hash,
	).Scan(&ref.ID, &ref.Status)
	if err != nil {
		return JobRef{}, false, err
	}
	return ref, false, nil
}

func (s *Store) Get(ctx context.Context, id uuid.UUID) (Job, error) {
	var job Job
	var result []byte
	err := s.pool.QueryRow(ctx, `
		SELECT id, input, status, attempts, result, error, created_at, updated_at
		FROM jobs WHERE id = $1`, id,
	).Scan(&job.ID, &job.Input, &job.Status, &job.Attempts, &result, &job.Error, &job.CreatedAt, &job.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, err
	}
	if result != nil {
		job.Result = json.RawMessage(result)
	}
	return job, nil
}

// attempt is the fencing token Complete needs.
func (s *Store) Claim(ctx context.Context, id uuid.UUID) (input string, attempt int, ok bool, err error) {
	return s.claim(ctx, `
		UPDATE jobs SET status = 'processing', attempts = attempts + 1, updated_at = now()
		WHERE id = $1 AND (status = 'pending'
			OR (status = 'processing' AND updated_at < now() - make_interval(secs => $2)))
		RETURNING input, attempts`, id, claimLease.Seconds())
}

// ClaimRedelivered ignores the lease: the previous holder dropped the message.
func (s *Store) ClaimRedelivered(ctx context.Context, id uuid.UUID) (input string, attempt int, ok bool, err error) {
	return s.claim(ctx, `
		UPDATE jobs SET status = 'processing', attempts = attempts + 1, updated_at = now()
		WHERE id = $1 AND status IN ('pending', 'processing')
		RETURNING input, attempts`, id)
}

func (s *Store) claim(ctx context.Context, query string, args ...any) (input string, attempt int, ok bool, err error) {
	err = s.pool.QueryRow(ctx, query, args...).Scan(&input, &attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", 0, false, nil
	}
	if err != nil {
		return "", 0, false, err
	}
	return input, attempt, true, nil
}

// Complete writes only if attempt still owns the job; owned reports that.
func (s *Store) Complete(ctx context.Context, id uuid.UUID, attempt int, result json.RawMessage) (owned bool, err error) {
	return s.fencedUpdate(ctx, `
		UPDATE jobs SET status = 'done', result = $3, error = NULL, updated_at = now()
		WHERE id = $1 AND status = 'processing' AND attempts = $2`, id, attempt, result)
}

// Retry hands the job back as 'pending' for a later attempt; fenced like Complete.
func (s *Store) Retry(ctx context.Context, id uuid.UUID, attempt int, errMsg string) (owned bool, err error) {
	return s.fencedUpdate(ctx, `
		UPDATE jobs SET status = 'pending', error = $3, updated_at = now()
		WHERE id = $1 AND status = 'processing' AND attempts = $2`, id, attempt, errMsg)
}

// Fail marks the job 'failed' for good; fenced like Complete.
func (s *Store) Fail(ctx context.Context, id uuid.UUID, attempt int, errMsg string) (owned bool, err error) {
	return s.fencedUpdate(ctx, `
		UPDATE jobs SET status = 'failed', error = $3, updated_at = now()
		WHERE id = $1 AND status = 'processing' AND attempts = $2`, id, attempt, errMsg)
}

// Queries must match id = $1 and attempts = $2.
func (s *Store) fencedUpdate(ctx context.Context, query string, id uuid.UUID, attempt int, value any) (owned bool, err error) {
	tag, err := s.pool.Exec(ctx, query, id, attempt, value)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Uses $1 = pending age and $2 = lease, both in seconds.
const stuckCondition = `
	((status = 'pending' AND updated_at < now() - make_interval(secs => $1))
	 OR (status = 'processing' AND updated_at < now() - make_interval(secs => $2)))`

// Any fixed number works; every worker process must use the same one.
const reconcileLockKey int64 = 0x6a6f6273

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// FindStuck returns jobs that should already have been picked up, oldest first.
func (s *Store) FindStuck(ctx context.Context, pendingAge time.Duration, limit int) ([]uuid.UUID, error) {
	return findStuck(ctx, s.pool, pendingAge, limit)
}

func findStuck(ctx context.Context, q querier, pendingAge time.Duration, limit int) ([]uuid.UUID, error) {
	rows, err := q.Query(ctx, `SELECT id FROM jobs WHERE `+stuckCondition+`
		ORDER BY updated_at LIMIT $3`, pendingAge.Seconds(), claimLease.Seconds(), limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

type ReconcileResult struct {
	Skipped     bool
	Found       int
	Republished int
}

// Reconcile republishes stuck jobs unless another process holds the lock.
// Republished jobs become fresh 'pending' so they aren't found again soon.
func (s *Store) Reconcile(ctx context.Context, pendingAge time.Duration, limit int, republish func(context.Context, uuid.UUID) error) (ReconcileResult, error) {
	var result ReconcileResult
	// Commit even on shutdown, or published jobs would be republished.
	dbCtx := context.WithoutCancel(ctx)

	err := pgx.BeginFunc(dbCtx, s.pool, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(dbCtx, `SELECT pg_try_advisory_xact_lock($1)`, reconcileLockKey).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			result.Skipped = true
			return nil
		}

		ids, err := findStuck(dbCtx, tx, pendingAge, limit)
		if err != nil {
			return err
		}
		result.Found = len(ids)

		var republished []uuid.UUID
		for _, id := range ids {
			if ctx.Err() != nil {
				break
			}
			if republish(ctx, id) == nil {
				republished = append(republished, id)
			}
		}
		result.Republished = len(republished)
		if len(republished) == 0 {
			return nil
		}

		// Re-checking the condition skips jobs a worker claimed meanwhile.
		_, err = tx.Exec(dbCtx, `
			UPDATE jobs SET status = 'pending', updated_at = now()
			WHERE id = ANY($3) AND `+stuckCondition,
			pendingAge.Seconds(), claimLease.Seconds(), republished)
		return err
	})
	return result, err
}
