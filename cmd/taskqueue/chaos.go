package main

import (
	"context"
	crand "crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/ismacilgalony/taskqueue"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type chaosResult struct {
	succeeded, credits, credited, retried int64
}

func chaos(ctx context.Context, args []string) (err error) {
	flags := flag.NewFlagSet("chaos", flag.ExitOnError)
	jobs := flags.Int("jobs", 100000, "jobs to run")
	count := flags.Int("workers", 4, "worker processes")
	concurrency := flags.Int("concurrency", 32, "jobs per worker")
	killEvery := flags.Duration("kill-every", 500*time.Millisecond, "time between kills, 0 for none")
	workTime := flags.Duration("work", 5*time.Millisecond, "simulated work per job")
	failRate := flags.Float64("fail-rate", 0.01, "share of attempts that fail")
	limit := flags.Duration("limit", 10*time.Minute, "give up after this long")
	_ = flags.Parse(args)
	if *jobs < 1 || *count < 1 || *concurrency < 1 || *failRate < 0 || *failRate >= 1 {
		return errors.New("jobs, workers and concurrency must be positive and fail-rate below 1")
	}

	schema := "chaos_" + strings.ToLower(crand.Text()[:12])
	admin, err := connect(ctx, databaseURL(), 2)
	if err != nil {
		return err
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, dropped := admin.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE")
		err = errors.Join(err, dropped)
	}()

	address, err := withSchema(databaseURL(), schema)
	if err != nil {
		return err
	}
	pool, err := connect(ctx, address, 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	payload, err := json.Marshal(chaosPayload{WorkMS: int(workTime.Milliseconds()), FailRate: *failRate})
	if err != nil {
		return err
	}
	if err := prepare(ctx, pool, *jobs, payload); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, *limit)
	defer cancel()
	fmt.Printf("%d jobs, %d workers, killing one every %s\n", *jobs, *count, *killEvery)
	fleet := &fleet{address: address, concurrency: *concurrency}
	defer fleet.stop()
	started := time.Now()
	for range *count {
		if err := fleet.start(); err != nil {
			return err
		}
	}
	kills, err := fleet.torment(ctx, pool, *killEvery)
	elapsed := time.Since(started)
	if err != nil {
		return err
	}
	fleet.stop()
	return verify(ctx, pool, int64(*jobs), kills, elapsed)
}

func withSchema(address, schema string) (string, error) {
	parsed, err := url.Parse(address)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") {
		return "", errors.New(databaseVariable + " must be a postgres:// URL")
	}
	query := parsed.Query()
	query.Set("search_path", schema)
	parsed.RawQuery = query.Encode()
	return parsed.String(), nil
}

func prepare(ctx context.Context, pool *pgxpool.Pool, jobs int, payload []byte) error {
	if err := taskqueue.New(pool).Migrate(ctx); err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, "CREATE TABLE credits (job_id bigint NOT NULL)"); err != nil {
		return err
	}
	_, err := pool.CopyFrom(ctx, pgx.Identifier{"jobs"},
		[]string{"queue", "kind", "payload", "max_attempts"},
		pgx.CopyFromSlice(jobs, func(int) ([]any, error) {
			return []any{taskqueue.DefaultQueue, chaosKind, payload, 100}, nil
		}))
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, "ANALYZE jobs")
	return err
}

type fleet struct {
	address     string
	concurrency int
	processes   []*exec.Cmd
}

func (f *fleet) start() error {
	program, err := os.Executable()
	if err != nil {
		return err
	}
	process := exec.Command(program, "worker",
		"-concurrency", strconv.Itoa(f.concurrency), "-connections", "8",
		"-lease", "3s", "-poll", "50ms", "-backoff", "100ms", "-verbose=false")
	process.Env = append(os.Environ(), databaseVariable+"="+f.address)
	process.Stderr = os.Stderr
	if err := process.Start(); err != nil {
		return err
	}
	f.processes = append(f.processes, process)
	return nil
}

func (f *fleet) killOne() error {
	index := rand.IntN(len(f.processes))
	victim := f.processes[index]
	f.processes = append(f.processes[:index], f.processes[index+1:]...)
	if err := victim.Process.Kill(); err != nil {
		return fmt.Errorf("a worker exited on its own: %w", err)
	}
	_ = victim.Wait()
	return f.start()
}

func (f *fleet) stop() {
	for _, process := range f.processes {
		_ = process.Process.Kill()
		_ = process.Wait()
	}
	f.processes = nil
}

func (f *fleet) torment(ctx context.Context, pool *pgxpool.Pool, every time.Duration) (int, error) {
	check := time.NewTicker(100 * time.Millisecond)
	defer check.Stop()
	kills := 0
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return kills, fmt.Errorf("stopped before every job finished: %w", ctx.Err())
		case <-check.C:
		}
		var remaining bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM jobs WHERE state = 'pending')
			OR EXISTS (SELECT FROM jobs WHERE state = 'running')`).Scan(&remaining)
		if err != nil {
			return kills, err
		}
		if !remaining {
			return kills, nil
		}
		if every > 0 && time.Since(last) >= every {
			if err := f.killOne(); err != nil {
				return kills, err
			}
			kills++
			last = time.Now()
		}
	}
}

func verify(ctx context.Context, pool *pgxpool.Pool, jobs int64, kills int, elapsed time.Duration) error {
	var r chaosResult
	err := pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM jobs WHERE state = 'succeeded'),
			(SELECT count(*) FROM credits),
			(SELECT count(DISTINCT job_id) FROM credits),
			(SELECT coalesce(sum(attempt - 1), 0) FROM jobs)`,
	).Scan(&r.succeeded, &r.credits, &r.credited, &r.retried)
	if err != nil {
		return err
	}
	fmt.Printf("Finished in        %s\n", elapsed.Round(10*time.Millisecond))
	fmt.Printf("Throughput         %.0f jobs/s\n", float64(jobs)/elapsed.Seconds())
	fmt.Printf("Workers killed     %d\n", kills)
	fmt.Printf("Repeated attempts  %d\n", r.retried)
	fmt.Printf("Jobs lost          %d\n", jobs-r.credited)
	fmt.Printf("Duplicate effects  %d\n", r.credits-r.credited)
	if r.succeeded != jobs || r.credited != jobs || r.credits != jobs {
		return errors.New("verification failed")
	}
	return nil
}
