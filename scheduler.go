package taskqueue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/jackc/pgx/v5"
	"github.com/robfig/cron/v3"
)

const scheduleColumns = `name, cron, timezone, queue, kind, payload, max_attempts, next_run_at`

type Schedule struct {
	Name        string          `json:"name"`
	Cron        string          `json:"cron"`
	Timezone    string          `json:"timezone"`
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	MaxAttempts int             `json:"max_attempts"`
	NextRunAt   time.Time       `json:"next_run_at"`
}

func (s Schedule) Next(after time.Time) (time.Time, error) {
	location, err := time.LoadLocation(s.Timezone)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: unknown timezone %q", ErrInvalid, s.Timezone)
	}
	if strings.Contains(s.Cron, "TZ=") {
		return time.Time{}, fmt.Errorf("%w: set timezone separately from cron", ErrInvalid)
	}
	parsed, err := cron.ParseStandard(s.Cron)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: cron: %v", ErrInvalid, err)
	}
	next := parsed.Next(after.In(location))
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("%w: cron %q never runs", ErrInvalid, s.Cron)
	}
	return next, nil
}

func (s Schedule) job() NewJob {
	return NewJob{Queue: s.Queue, Kind: s.Kind, Payload: s.Payload, MaxAttempts: s.MaxAttempts}
}

func (q *Queue) SaveSchedule(ctx context.Context, s Schedule) (Schedule, error) {
	if s.Name == "" {
		return s, fmt.Errorf("%w: name is required", ErrInvalid)
	}
	if s.Timezone == "" {
		s.Timezone = "UTC"
	}
	job := s.job()
	if err := job.normalize(); err != nil {
		return s, err
	}
	var now time.Time
	if err := q.pool.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return s, err
	}
	next, err := s.Next(now)
	if err != nil {
		return s, err
	}
	rows, err := q.pool.Query(ctx, `
		INSERT INTO schedules (`+scheduleColumns+`) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (name) DO UPDATE SET cron = excluded.cron, timezone = excluded.timezone,
			queue = excluded.queue, kind = excluded.kind, payload = excluded.payload,
			max_attempts = excluded.max_attempts, next_run_at = excluded.next_run_at
		RETURNING `+scheduleColumns,
		s.Name, s.Cron, s.Timezone, job.Queue, job.Kind, job.Payload, job.MaxAttempts, next)
	if err != nil {
		return s, err
	}
	return pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Schedule])
}

func (q *Queue) Schedules(ctx context.Context) ([]Schedule, error) {
	rows, err := q.pool.Query(ctx, `SELECT `+scheduleColumns+` FROM schedules ORDER BY name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Schedule])
}

func (q *Queue) DeleteSchedule(ctx context.Context, name string) error {
	tag, err := q.pool.Exec(ctx, `DELETE FROM schedules WHERE name = $1`, name)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

func (q *Queue) fireOne(ctx context.Context) (bool, error) {
	fired := false
	err := pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		var now time.Time
		if err := tx.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT `+scheduleColumns+` FROM schedules WHERE next_run_at <= $1
			ORDER BY next_run_at LIMIT 1 FOR UPDATE SKIP LOCKED`, now)
		if err != nil {
			return err
		}
		schedule, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Schedule])
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		next, err := schedule.Next(now)
		if err != nil {
			return err
		}
		if _, _, err := EnqueueIn(ctx, tx, schedule.job()); err != nil {
			return err
		}
		fired = true
		_, err = tx.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE name = $1`,
			schedule.Name, next)
		return err
	})
	return fired && err == nil, err
}

func (q *Queue) FireDue(ctx context.Context) (int, error) {
	count := 0
	for {
		fired, err := q.fireOne(ctx)
		if err != nil || !fired {
			return count, err
		}
		count++
	}
}

func (q *Queue) RunScheduler(ctx context.Context, log *slog.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if _, err := q.FireDue(ctx); err != nil && ctx.Err() == nil {
			log.Error("scheduler failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
