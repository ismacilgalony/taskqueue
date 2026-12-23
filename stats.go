package taskqueue

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

type Stats struct {
	Pending    int64 `json:"pending"`
	Running    int64 `json:"running"`
	Dead       int64 `json:"dead"`
	LastMinute int64 `json:"last_minute"`
}

type WorkerInfo struct {
	ID          string    `json:"id"`
	Queues      []string  `json:"queues"`
	Concurrency int       `json:"concurrency"`
	Running     int       `json:"running"`
	StartedAt   time.Time `json:"started_at"`
	LastSeenAt  time.Time `json:"last_seen_at"`
	SilentFor   float64   `json:"silent_for_seconds"`
}

func (q *Queue) Stats(ctx context.Context) (Stats, error) {
	var s Stats
	err := q.pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM jobs WHERE state = 'pending'),
			(SELECT count(*) FROM jobs WHERE state = 'running'),
			(SELECT count(*) FROM jobs WHERE state = 'dead'),
			(SELECT count(*) FROM jobs
				WHERE state = 'succeeded' AND finished_at > now() - interval '1 minute')`,
	).Scan(&s.Pending, &s.Running, &s.Dead, &s.LastMinute)
	return s, err
}

func (q *Queue) Workers(ctx context.Context) ([]WorkerInfo, error) {
	rows, err := q.pool.Query(ctx, `
		SELECT id, queues, concurrency, running, started_at, last_seen_at,
			extract(epoch FROM now() - last_seen_at)::float8
		FROM workers ORDER BY last_seen_at DESC LIMIT 100`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[WorkerInfo])
}
