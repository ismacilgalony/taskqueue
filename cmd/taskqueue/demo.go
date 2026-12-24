package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/ismacilgalony/taskqueue"
	"github.com/jackc/pgx/v5"
)

const chaosKind = "chaos.credit"

type chaosPayload struct {
	WorkMS   int     `json:"work_ms"`
	FailRate float64 `json:"fail_rate"`
}

func registerDemo(worker *taskqueue.Worker) {
	worker.Handle("print", printJob)
	worker.Handle("sleep", sleepJob)
	worker.Handle("fail", failJob)
	worker.Handle(chaosKind, creditJob)
}

func printJob(_ context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
	slog.Info("print", "job", job.ID, "payload", string(job.Payload))
	return nil, nil
}

func sleepJob(ctx context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
	var payload struct {
		Seconds float64 `json:"seconds"`
	}
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return nil, taskqueue.Permanent(err)
	}
	return nil, sleep(ctx, time.Duration(payload.Seconds*float64(time.Second)))
}

func failJob(context.Context, taskqueue.Job) (taskqueue.Effect, error) {
	return nil, errors.New("this job always fails")
}

func creditJob(ctx context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
	var payload chaosPayload
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return nil, taskqueue.Permanent(err)
	}
	if err := sleep(ctx, time.Duration(payload.WorkMS)*time.Millisecond); err != nil {
		return nil, err
	}
	if rand.Float64() < payload.FailRate {
		return nil, fmt.Errorf("simulated failure on attempt %d", job.Attempt)
	}
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO credits (job_id) VALUES ($1)", job.ID)
		return err
	}, nil
}

func sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}
