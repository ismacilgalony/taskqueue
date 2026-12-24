package taskqueue_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"crypto/rand"

	"github.com/ismacilgalony/taskqueue"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func setup(t *testing.T) (*taskqueue.Queue, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("TASKQUEUE_DATABASE_URL")
	if url == "" {
		t.Skip("set TASKQUEUE_DATABASE_URL to run database tests")
	}
	ctx := context.Background()
	schema := "test_" + strings.ToLower(rand.Text()[:12])
	config, err := pgxpool.ParseConfig(url)
	check(t, err)
	config.ConnConfig.RuntimeParams["search_path"] = schema
	config.MaxConns = 6
	pool, err := pgxpool.NewWithConfig(ctx, config)
	check(t, err)
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema)
	check(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		if err != nil {
			t.Error(err)
		}
		pool.Close()
	})
	queue := taskqueue.New(pool)
	check(t, queue.Migrate(ctx))
	_, err = pool.Exec(ctx, "CREATE TABLE effects (job_id bigint)")
	check(t, err)
	return queue, pool
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func enqueue(t *testing.T, queue *taskqueue.Queue, job taskqueue.NewJob) taskqueue.Job {
	t.Helper()
	created, _, err := queue.Enqueue(context.Background(), job)
	check(t, err)
	return created
}

func waitFor(t *testing.T, queue *taskqueue.Queue, id int64, state taskqueue.State) taskqueue.Job {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		job, err := queue.Get(context.Background(), id)
		check(t, err)
		if job.State == state {
			return job
		}
		if time.Now().After(deadline) {
			t.Fatalf("job is %s after %d attempts (%s), want %s", job.State, job.Attempt, job.LastError, state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func run(t *testing.T, queue *taskqueue.Queue, options taskqueue.Options, handler taskqueue.Handler) func() {
	t.Helper()
	options.Poll = 10 * time.Millisecond
	options.Logger = slog.New(slog.DiscardHandler)
	if options.Backoff.Base == 0 {
		options.Backoff.Base = 5 * time.Millisecond
	}
	worker := taskqueue.NewWorker(queue, options)
	worker.Handle("test", handler)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(stop)
	return stop
}

func record(job taskqueue.Job) taskqueue.Effect {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO effects (job_id) VALUES ($1)", job.ID)
		return err
	}
}

func effects(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var count int
	check(t, pool.QueryRow(context.Background(), "SELECT count(*) FROM effects").Scan(&count))
	return count
}

func TestIdempotencyKey(t *testing.T) {
	t.Parallel()
	queue, _ := setup(t)
	ctx := context.Background()
	job := taskqueue.NewJob{Kind: "test", Payload: json.RawMessage(`{"a": 1}`), IdempotencyKey: "order-1"}
	first, created, err := queue.Enqueue(ctx, job)
	check(t, err)
	if !created {
		t.Fatal("first job was not created")
	}
	job.Payload = json.RawMessage(`{"a":1}`)
	second, created, err := queue.Enqueue(ctx, job)
	check(t, err)
	if created || second.ID != first.ID {
		t.Fatalf("got job %d, want the original %d", second.ID, first.ID)
	}
	job.Payload = json.RawMessage(`{"a": 2}`)
	if _, _, err := queue.Enqueue(ctx, job); !errors.Is(err, taskqueue.ErrKeyConflict) {
		t.Fatalf("got %v, want a key conflict", err)
	}
}

func TestManyWorkersRunEachJobOnce(t *testing.T) {
	t.Parallel()
	queue, pool := setup(t)
	const jobs = 200
	var calls atomic.Int64
	ids := make([]int64, jobs)
	for i := range ids {
		ids[i] = enqueue(t, queue, taskqueue.NewJob{Kind: "test"}).ID
	}
	for range 3 {
		run(t, queue, taskqueue.Options{}, func(_ context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
			calls.Add(1)
			return record(job), nil
		})
	}
	for _, id := range ids {
		waitFor(t, queue, id, taskqueue.Succeeded)
	}
	if calls.Load() != jobs || effects(t, pool) != jobs {
		t.Fatalf("%d calls and %d effects for %d jobs", calls.Load(), effects(t, pool), jobs)
	}
}

func TestRetriesThenDeadLetterThenManualRetry(t *testing.T) {
	t.Parallel()
	queue, _ := setup(t)
	var healthy atomic.Bool
	run(t, queue, taskqueue.Options{}, func(context.Context, taskqueue.Job) (taskqueue.Effect, error) {
		if healthy.Load() {
			return nil, nil
		}
		return nil, errors.New("bad\x00 gateway")
	})
	id := enqueue(t, queue, taskqueue.NewJob{Kind: "test", MaxAttempts: 3}).ID
	dead := waitFor(t, queue, id, taskqueue.Dead)
	if dead.Attempt != 3 || dead.LastError != "bad gateway" {
		t.Fatalf("got %d attempts and error %q", dead.Attempt, dead.LastError)
	}
	letters, err := queue.DeadLetters(context.Background(), 10)
	check(t, err)
	if len(letters) != 1 {
		t.Fatalf("got %d dead letters, want 1", len(letters))
	}
	healthy.Store(true)
	_, err = queue.Retry(context.Background(), id)
	check(t, err)
	waitFor(t, queue, id, taskqueue.Succeeded)
	if _, err := queue.Retry(context.Background(), id); !errors.Is(err, taskqueue.ErrNotFound) {
		t.Fatalf("retrying a finished job returned %v", err)
	}
}

func TestPermanentErrorsAndPanics(t *testing.T) {
	t.Parallel()
	queue, _ := setup(t)
	run(t, queue, taskqueue.Options{}, func(_ context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
		if job.MaxAttempts == 1 {
			panic("boom")
		}
		return nil, fmt.Errorf("wrapped: %w", taskqueue.Permanent(errors.New("bad input")))
	})
	permanent := enqueue(t, queue, taskqueue.NewJob{Kind: "test", MaxAttempts: 5}).ID
	panicking := enqueue(t, queue, taskqueue.NewJob{Kind: "test", MaxAttempts: 1}).ID
	if job := waitFor(t, queue, permanent, taskqueue.Dead); job.Attempt != 1 {
		t.Fatalf("permanent error used %d attempts", job.Attempt)
	}
	if job := waitFor(t, queue, panicking, taskqueue.Dead); job.LastError != "panic: boom" {
		t.Fatalf("got error %q", job.LastError)
	}
}

func TestFailedEffectRollsBack(t *testing.T) {
	t.Parallel()
	queue, pool := setup(t)
	run(t, queue, taskqueue.Options{}, func(_ context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
		return func(ctx context.Context, tx pgx.Tx) error {
			if err := record(job)(ctx, tx); err != nil {
				return err
			}
			if job.Attempt < 3 {
				return errors.New("failed after writing")
			}
			return nil
		}, nil
	})
	id := enqueue(t, queue, taskqueue.NewJob{Kind: "test"}).ID
	waitFor(t, queue, id, taskqueue.Succeeded)
	if count := effects(t, pool); count != 1 {
		t.Fatalf("got %d effects, want 1", count)
	}
}

func TestHeartbeatsKeepLongJobs(t *testing.T) {
	t.Parallel()
	queue, _ := setup(t)
	run(t, queue, taskqueue.Options{Lease: 300 * time.Millisecond},
		func(context.Context, taskqueue.Job) (taskqueue.Effect, error) {
			time.Sleep(time.Second)
			return nil, nil
		})
	id := enqueue(t, queue, taskqueue.NewJob{Kind: "test"}).ID
	if job := waitFor(t, queue, id, taskqueue.Succeeded); job.Attempt != 1 {
		t.Fatalf("job took %d attempts, want 1", job.Attempt)
	}
}

func TestStaleWorkerCannotApplyItsResult(t *testing.T) {
	t.Parallel()
	queue, pool := setup(t)
	ctx := context.Background()
	started := make(chan struct{})
	release := make(chan struct{})
	stale := run(t, queue, taskqueue.Options{Lease: time.Minute},
		func(_ context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
			if job.Attempt == 1 {
				close(started)
				<-release
			}
			return record(job), nil
		})
	id := enqueue(t, queue, taskqueue.NewJob{Kind: "test"}).ID
	<-started
	_, err := pool.Exec(ctx, "UPDATE jobs SET lease_expires_at = now() - interval '1 second'")
	check(t, err)
	recovered, err := queue.Reap(ctx)
	check(t, err)
	if recovered != 1 {
		t.Fatalf("recovered %d jobs, want 1", recovered)
	}
	if job := waitFor(t, queue, id, taskqueue.Succeeded); job.Attempt != 2 {
		t.Fatalf("got attempt %d, want 2", job.Attempt)
	}
	close(release)
	stale()
	if count := effects(t, pool); count != 1 {
		t.Fatalf("got %d effects, want 1", count)
	}
}

func TestCrashingJobEventuallyDies(t *testing.T) {
	t.Parallel()
	queue, pool := setup(t)
	ctx := context.Background()
	id := enqueue(t, queue, taskqueue.NewJob{Kind: "test", MaxAttempts: 2}).ID
	_, err := pool.Exec(ctx, `UPDATE jobs SET state = 'running', attempt = 2,
		lease_expires_at = now() - interval '1 second'`)
	check(t, err)
	_, err = queue.Reap(ctx)
	check(t, err)
	waitFor(t, queue, id, taskqueue.Dead)
}

func TestShutdownReturnsUnfinishedJobs(t *testing.T) {
	t.Parallel()
	queue, _ := setup(t)
	started := make(chan struct{})
	stop := run(t, queue, taskqueue.Options{Grace: 50 * time.Millisecond},
		func(ctx context.Context, _ taskqueue.Job) (taskqueue.Effect, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		})
	id := enqueue(t, queue, taskqueue.NewJob{Kind: "test"}).ID
	<-started
	stop()
	if job := waitFor(t, queue, id, taskqueue.Pending); job.Attempt != 0 {
		t.Fatalf("shutdown used up %d attempts", job.Attempt)
	}
	workers, err := queue.Workers(context.Background())
	check(t, err)
	if len(workers) != 0 {
		t.Fatalf("%d workers still registered", len(workers))
	}
}

func TestTimeout(t *testing.T) {
	t.Parallel()
	queue, _ := setup(t)
	run(t, queue, taskqueue.Options{Timeout: 30 * time.Millisecond},
		func(ctx context.Context, _ taskqueue.Job) (taskqueue.Effect, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
	id := enqueue(t, queue, taskqueue.NewJob{Kind: "test", MaxAttempts: 1}).ID
	if job := waitFor(t, queue, id, taskqueue.Dead); job.LastError != "job timed out" {
		t.Fatalf("got error %q", job.LastError)
	}
}

func TestQueuePriorityAndDelay(t *testing.T) {
	t.Parallel()
	queue, _ := setup(t)
	later := time.Now().Add(time.Hour)
	delayed := enqueue(t, queue, taskqueue.NewJob{Queue: "high", Kind: "test", RunAt: &later}).ID
	low := enqueue(t, queue, taskqueue.NewJob{Queue: "low", Kind: "test"}).ID
	high := enqueue(t, queue, taskqueue.NewJob{Queue: "high", Kind: "test"}).ID
	order := make(chan int64, 3)
	run(t, queue, taskqueue.Options{Queues: []string{"high", "low"}, Concurrency: 1},
		func(_ context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
			order <- job.ID
			return nil, nil
		})
	waitFor(t, queue, low, taskqueue.Succeeded)
	if first := <-order; first != high {
		t.Fatalf("job %d ran first, want %d", first, high)
	}
	waitFor(t, queue, delayed, taskqueue.Pending)
}

func TestScheduleFiresOnceAcrossSchedulers(t *testing.T) {
	t.Parallel()
	queue, pool := setup(t)
	ctx := context.Background()
	_, err := queue.SaveSchedule(ctx, taskqueue.Schedule{Name: "report", Cron: "0 9 * * *", Kind: "test"})
	check(t, err)
	_, err = pool.Exec(ctx, "UPDATE schedules SET next_run_at = now() - interval '3 days'")
	check(t, err)
	results := make(chan error, 5)
	for range 5 {
		go func() {
			_, err := queue.FireDue(ctx)
			results <- err
		}()
	}
	for range 5 {
		check(t, <-results)
	}
	stats, err := queue.Stats(ctx)
	check(t, err)
	if stats.Pending != 1 {
		t.Fatalf("schedule created %d jobs, want 1", stats.Pending)
	}
	schedules, err := queue.Schedules(ctx)
	check(t, err)
	if !schedules[0].NextRunAt.After(time.Now()) {
		t.Fatal("next run is not in the future")
	}
}

func TestPrune(t *testing.T) {
	t.Parallel()
	queue, pool := setup(t)
	ctx := context.Background()
	enqueue(t, queue, taskqueue.NewJob{Kind: "test"})
	enqueue(t, queue, taskqueue.NewJob{Kind: "test"})
	_, err := pool.Exec(ctx, `UPDATE jobs SET state = 'succeeded', finished_at = now() - interval '2 days'
		WHERE id = (SELECT min(id) FROM jobs)`)
	check(t, err)
	removed, err := queue.Prune(ctx, 24*time.Hour)
	check(t, err)
	if removed != 1 {
		t.Fatalf("pruned %d jobs, want 1", removed)
	}
}
