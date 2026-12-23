package taskqueue

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	DefaultQueue       = "default"
	DefaultMaxAttempts = 10
	migrationLock      = 7265417301
	jobColumns         = `id, queue, kind, payload, state, attempt, max_attempts,
		coalesce(idempotency_key, ''), coalesce(worker_id, ''), last_error,
		run_at, created_at, finished_at, lease_token`
)

var (
	ErrNotFound    = errors.New("not found")
	ErrKeyConflict = errors.New("idempotency key was already used for a different job")
	ErrInvalid     = errors.New("invalid request")
	ErrLeaseLost   = errors.New("lease lost")
)

//go:embed schema.sql
var schema string

type State string

const (
	Pending   State = "pending"
	Running   State = "running"
	Succeeded State = "succeeded"
	Dead      State = "dead"
)

type Job struct {
	ID             int64           `json:"id"`
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	State          State           `json:"state"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	WorkerID       string          `json:"worker_id,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	RunAt          time.Time       `json:"run_at"`
	CreatedAt      time.Time       `json:"created_at"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`

	leaseToken int64
}

type NewJob struct {
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	MaxAttempts    int             `json:"max_attempts"`
	IdempotencyKey string          `json:"idempotency_key"`
	RunAt          *time.Time      `json:"run_at"`
}

type DB interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type Queue struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Queue {
	return &Queue{pool: pool}
}

func (q *Queue) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(migrationLock)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
}

func (n *NewJob) normalize() error {
	if n.Queue == "" {
		n.Queue = DefaultQueue
	}
	if n.MaxAttempts == 0 {
		n.MaxAttempts = DefaultMaxAttempts
	}
	if len(bytes.TrimSpace(n.Payload)) == 0 {
		n.Payload = json.RawMessage("{}")
	}
	switch {
	case n.Kind == "":
		return fmt.Errorf("%w: kind is required", ErrInvalid)
	case n.MaxAttempts < 1 || n.MaxAttempts > 1000:
		return fmt.Errorf("%w: max_attempts must be between 1 and 1000", ErrInvalid)
	case !json.Valid(n.Payload):
		return fmt.Errorf("%w: payload is not valid JSON", ErrInvalid)
	}
	return nil
}

func (q *Queue) Enqueue(ctx context.Context, job NewJob) (Job, bool, error) {
	return EnqueueIn(ctx, q.pool, job)
}

func EnqueueIn(ctx context.Context, db DB, job NewJob) (Job, bool, error) {
	if err := job.normalize(); err != nil {
		return Job{}, false, err
	}
	created, err := scanOne(db.Query(ctx, `
		INSERT INTO jobs (queue, kind, payload, max_attempts, idempotency_key, run_at)
		VALUES ($1, $2, $3, $4, nullif($5, ''), coalesce($6, now()))
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING `+jobColumns,
		job.Queue, job.Kind, job.Payload, job.MaxAttempts, job.IdempotencyKey, job.RunAt))
	if err == nil {
		return created, true, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return Job{}, false, err
	}
	existing, err := scanOne(db.Query(ctx,
		`SELECT `+jobColumns+` FROM jobs
		WHERE idempotency_key = $1 AND queue = $2 AND kind = $3 AND payload = $4::jsonb`,
		job.IdempotencyKey, job.Queue, job.Kind, job.Payload))
	if errors.Is(err, ErrNotFound) {
		return Job{}, false, ErrKeyConflict
	}
	return existing, false, err
}

func (q *Queue) Get(ctx context.Context, id int64) (Job, error) {
	return scanOne(q.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
}

func (q *Queue) DeadLetters(ctx context.Context, limit int) ([]Job, error) {
	return scanAll(q.pool.Query(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE state = 'dead' ORDER BY id DESC LIMIT $1`, limit))
}

func (q *Queue) Retry(ctx context.Context, id int64) (Job, error) {
	return scanOne(q.pool.Query(ctx, `
		UPDATE jobs SET state = 'pending', attempt = 0, run_at = now(), finished_at = NULL
		WHERE id = $1 AND state = 'dead'
		RETURNING `+jobColumns, id))
}

func (q *Queue) Prune(ctx context.Context, age time.Duration) (int64, error) {
	tag, err := q.pool.Exec(ctx,
		`DELETE FROM jobs WHERE state = 'succeeded' AND finished_at < now() - $1::interval`, age)
	return tag.RowsAffected(), err
}

func (q *Queue) claim(ctx context.Context, w *Worker, queue string, limit int) ([]Job, error) {
	return scanAll(q.pool.Query(ctx, `
		WITH ready AS (
			SELECT id FROM jobs
			WHERE state = 'pending' AND queue = $1 AND kind = ANY($2) AND run_at <= now()
			ORDER BY run_at, id
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs SET state = 'running', attempt = attempt + 1, lease_token = lease_token + 1,
			worker_id = $4, lease_expires_at = now() + $5::interval
		WHERE id IN (SELECT id FROM ready)
		RETURNING `+jobColumns,
		queue, w.kinds(), limit, w.id, w.options.Lease))
}

func (q *Queue) complete(ctx context.Context, job Job, effect Effect) error {
	const finish = `
		UPDATE jobs SET state = 'succeeded', finished_at = now(), lease_expires_at = NULL, last_error = ''
		WHERE id = $1 AND lease_token = $2 AND state = 'running'`
	return pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		if err := fenced(tx.Exec(ctx, finish, job.ID, job.leaseToken)); err != nil {
			return err
		}
		if effect == nil {
			return nil
		}
		return effect(ctx, tx)
	})
}

func (q *Queue) fail(ctx context.Context, job Job, cause error, permanent bool, delay time.Duration) error {
	return fenced(q.pool.Exec(ctx, `
		UPDATE jobs SET
			state = CASE WHEN $3 OR attempt >= max_attempts THEN 'dead' ELSE 'pending' END,
			finished_at = CASE WHEN $3 OR attempt >= max_attempts THEN now() END,
			run_at = now() + $4::interval, lease_expires_at = NULL, last_error = $5
		WHERE id = $1 AND lease_token = $2 AND state = 'running'`,
		job.ID, job.leaseToken, permanent, delay, errorText(cause)))
}

func (q *Queue) release(ctx context.Context, job Job) error {
	return fenced(q.pool.Exec(ctx, `
		UPDATE jobs SET state = 'pending', attempt = attempt - 1, lease_expires_at = NULL
		WHERE id = $1 AND lease_token = $2 AND state = 'running'`,
		job.ID, job.leaseToken))
}

func (q *Queue) heartbeat(ctx context.Context, w *Worker, leases []lease) (map[lease]bool, error) {
	held := make(map[lease]bool, len(leases))
	ids := make([]int64, len(leases))
	tokens := make([]int64, len(leases))
	for i, l := range leases {
		ids[i], tokens[i] = l.id, l.token
	}
	err := pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO workers (id, queues, concurrency, running) VALUES ($1, $2, $3, $4)
			ON CONFLICT (id) DO UPDATE SET running = excluded.running, last_seen_at = now()`,
			w.id, w.options.Queues, w.options.Concurrency, len(ids))
		if err != nil || len(ids) == 0 {
			return err
		}
		rows, err := tx.Query(ctx, `
			WITH held AS (
				SELECT jobs.id FROM jobs
				JOIN unnest($1::bigint[], $2::bigint[]) AS mine (id, token)
					ON jobs.id = mine.id AND jobs.lease_token = mine.token
				WHERE jobs.state = 'running'
				ORDER BY jobs.id
				FOR UPDATE OF jobs
			)
			UPDATE jobs SET lease_expires_at = now() + $3::interval
			WHERE id IN (SELECT id FROM held)
			RETURNING id, lease_token`, ids, tokens, w.options.Lease)
		if err != nil {
			return err
		}
		var l lease
		_, err = pgx.ForEachRow(rows, []any{&l.id, &l.token}, func() error {
			held[l] = true
			return nil
		})
		return err
	})
	return held, err
}

func (q *Queue) Reap(ctx context.Context) (int64, error) {
	tag, err := q.pool.Exec(ctx, `
		WITH expired AS (
			SELECT id FROM jobs
			WHERE state = 'running' AND lease_expires_at < now()
			ORDER BY lease_expires_at
			LIMIT 1000
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs SET
			state = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'pending' END,
			finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
			run_at = now(), lease_expires_at = NULL, last_error = 'worker stopped responding'
		WHERE id IN (SELECT id FROM expired)`)
	if err != nil {
		return 0, err
	}
	_, err = q.pool.Exec(ctx, `DELETE FROM workers WHERE last_seen_at < now() - interval '1 hour'`)
	return tag.RowsAffected(), err
}

func (q *Queue) unregister(ctx context.Context, id string) error {
	_, err := q.pool.Exec(ctx, `DELETE FROM workers WHERE id = $1`, id)
	return err
}

func fenced(tag pgconn.CommandTag, err error) error {
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return err
}

func errorText(err error) string {
	const limit = 2000
	text := bytes.ReplaceAll(bytes.ToValidUTF8([]byte(err.Error()), []byte("?")), []byte{0}, nil)
	if len(text) > limit {
		text = bytes.ToValidUTF8(text[:limit], nil)
	}
	return string(text)
}

func scanJob(row pgx.CollectableRow) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.Queue, &j.Kind, &j.Payload, &j.State, &j.Attempt, &j.MaxAttempts,
		&j.IdempotencyKey, &j.WorkerID, &j.LastError, &j.RunAt, &j.CreatedAt, &j.FinishedAt,
		&j.leaseToken)
	return j, err
}

func scanAll(rows pgx.Rows, err error) ([]Job, error) {
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanJob)
}

func scanOne(rows pgx.Rows, err error) (Job, error) {
	if err != nil {
		return Job{}, err
	}
	job, err := pgx.CollectExactlyOneRow(rows, scanJob)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return job, err
}
