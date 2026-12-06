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

func (s *Store) Claim(ctx context.Context, id uuid.UUID) (input string, ok bool, err error) {
	return s.claim(ctx, `
		UPDATE jobs SET status = 'processing', attempts = attempts + 1, updated_at = now()
		WHERE id = $1 AND (status = 'pending'
			OR (status = 'processing' AND updated_at < now() - make_interval(secs => $2)))
		RETURNING input`, id, claimLease.Seconds())
}

// ClaimRedelivered ignores the lease: the previous holder dropped the message.
func (s *Store) ClaimRedelivered(ctx context.Context, id uuid.UUID) (input string, ok bool, err error) {
	return s.claim(ctx, `
		UPDATE jobs SET status = 'processing', attempts = attempts + 1, updated_at = now()
		WHERE id = $1 AND status IN ('pending', 'processing')
		RETURNING input`, id)
}

func (s *Store) claim(ctx context.Context, query string, args ...any) (input string, ok bool, err error) {
	err = s.pool.QueryRow(ctx, query, args...).Scan(&input)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return input, true, nil
}

func (s *Store) Complete(ctx context.Context, id uuid.UUID, result json.RawMessage) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE jobs SET status = 'done', result = $2, error = NULL, updated_at = now()
		WHERE id = $1 AND status = 'processing'`, id, result)
	return err
}

// FindStuck returns jobs that should already have been picked up, oldest first.
func (s *Store) FindStuck(ctx context.Context, pendingAge time.Duration, limit int) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id FROM jobs
		WHERE (status = 'pending' AND updated_at < now() - make_interval(secs => $1))
		   OR (status = 'processing' AND updated_at < now() - make_interval(secs => $2))
		ORDER BY updated_at
		LIMIT $3`, pendingAge.Seconds(), claimLease.Seconds(), limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}
