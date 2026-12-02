CREATE TABLE jobs (
    id            UUID PRIMARY KEY,
    content_hash  TEXT NOT NULL UNIQUE,
    input         TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'processing', 'done', 'failed')),
    attempts      INT  NOT NULL DEFAULT 0,
    result        JSONB,
    error         TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX jobs_status_updated_idx ON jobs (status, updated_at);