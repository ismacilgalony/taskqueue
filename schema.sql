CREATE TABLE IF NOT EXISTS jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue text NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    state text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'running', 'succeeded', 'dead')),
    attempt integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL CHECK (max_attempts > 0),
    idempotency_key text UNIQUE,
    lease_token bigint NOT NULL DEFAULT 0,
    lease_expires_at timestamptz,
    worker_id text,
    last_error text NOT NULL DEFAULT '',
    run_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (queue, run_at, id) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS jobs_leases ON jobs (lease_expires_at) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS jobs_dead ON jobs (id) WHERE state = 'dead';
CREATE INDEX IF NOT EXISTS jobs_finished ON jobs (finished_at) WHERE state = 'succeeded';

CREATE TABLE IF NOT EXISTS workers (
    id text PRIMARY KEY,
    queues text[] NOT NULL,
    concurrency integer NOT NULL,
    running integer NOT NULL DEFAULT 0,
    started_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS schedules (
    name text PRIMARY KEY,
    cron text NOT NULL,
    timezone text NOT NULL,
    queue text NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    max_attempts integer NOT NULL CHECK (max_attempts > 0),
    next_run_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS schedules_due ON schedules (next_run_at);
