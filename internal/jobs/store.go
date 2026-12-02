package jobs

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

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
