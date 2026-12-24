# Task Queue

A distributed task queue and cron scheduler written in Go and backed by PostgreSQL. It keeps every job safe when workers crash, retries failures with exponential backoff, and commits each database effect once.

## Crash test/

The `chaos` command starts several worker processes, kills one at random every half second with `SIGKILL`, and counts what happened to each job:

```text
100000 jobs, 4 workers, killing one every 500ms
Finished in        26.42s
Throughput         3784 jobs/s
Workers killed     44
Repeated attempts  1905
Jobs lost          0
Duplicate effects  0
```

This ran on one 4-core Linux machine with PostgreSQL 16 on the same host. Each job did 5 ms of simulated work, and 1% of attempts failed on purpose. The command exits with an error if any job is lost or applied twice.

## Quick start

Requires Go 1.25 or later and Docker.

```sh
git clone https://github.com/ismacilgalony/taskqueue
cd taskqueue
docker compose up -d --wait
go build -o bin/taskqueue ./cmd/taskqueue
```

Start the server and a worker in separate terminals:

```sh
./bin/taskqueue serve
./bin/taskqueue worker
```

Open http://127.0.0.1:8080 for the dashboard, then add jobs:

```sh
curl http://127.0.0.1:8080/api/jobs -H 'Content-Type: application/json' \
  -d '{"kind": "print", "payload": {"hello": "world"}, "idempotency_key": "hello-1"}'

curl http://127.0.0.1:8080/api/jobs -H 'Content-Type: application/json' \
  -d '{"kind": "fail", "max_attempts": 2}'
```

The second job fails twice and lands in the dead letters, where the dashboard can retry it. To see the crash test yourself, run `./bin/taskqueue chaos`.

To use another database, set `TASKQUEUE_DATABASE_URL`.

## How it works

```mermaid
flowchart LR
  client[API client] --> jobs[(PostgreSQL)]
  scheduler[Cron scheduler] --> jobs
  jobs -- claim with a lease --> worker[Workers]
  worker -- heartbeat --> jobs
  worker -- result and effect --> jobs
  jobs -- out of attempts --> dead[Dead letters]
```

| Problem | Approach |
| --- | --- |
| Two workers want the same job | `FOR UPDATE SKIP LOCKED` gives each worker different rows without waiting |
| A worker crashes | Each job has a lease that heartbeats extend. When it expires, any other worker returns the job to the queue |
| A worker freezes, then comes back | Every claim gets a new lease token. Results with an old token are rejected |
| A job runs twice | The effect and the job's completion commit in one transaction, so only one run takes effect |
| A client sends the same request twice | A unique idempotency key returns the original job |
| A dependency is down | Failed jobs retry with exponential backoff and jitter |
| A job can never succeed | It moves to the dead letters after its last attempt, or at once for permanent errors |
| Several schedulers run at once | A row lock makes sure each scheduled run is created once. Runs missed during downtime collapse into one |

### Is this exactly-once?

A job can **run** more than once: a worker may finish the work and crash before saving the result. Its **database effect** is applied once, because the effect commits together with the job's completion.

That guarantee covers changes made through the transaction. For outside services such as payments or email, send them an idempotency key built from the job id.

## Writing a worker

```go
worker := taskqueue.NewWorker(queue, taskqueue.Options{Concurrency: 20})

worker.Handle("invoice.pay", func(ctx context.Context, job taskqueue.Job) (taskqueue.Effect, error) {
	var invoice struct{ ID int64 }
	if err := json.Unmarshal(job.Payload, &invoice); err != nil {
		return nil, taskqueue.Permanent(err)
	}
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE invoices SET paid = true WHERE id = $1", invoice.ID)
		return err
	}, nil
})

err := worker.Run(ctx)
```

Do slow work in the handler and keep the returned effect short, because it runs inside the transaction. Handlers must stop when `ctx` is cancelled.

`EnqueueIn` adds a job inside your own transaction, so the job exists only if your other changes commit.

## API

| Request | Purpose |
| --- | --- |
| `POST /api/jobs` | Add a job. Accepts `kind`, `queue`, `payload`, `max_attempts`, `idempotency_key` and `run_at` |
| `GET /api/jobs/{id}` | Read a job |
| `POST /api/jobs/{id}/retry` | Retry a dead job |
| `PUT /api/schedules/{name}` | Save a schedule. Accepts `cron`, `timezone`, `kind`, `queue`, `payload` and `max_attempts` |
| `DELETE /api/schedules/{name}` | Delete a schedule |
| `GET /api/overview` | Counts, workers, dead letters and schedules |

The server listens on localhost only. To expose it, set `TASKQUEUE_TOKEN`, put it behind HTTPS and pass `-addr`. Clients then send `Authorization: Bearer TOKEN`.

## Limits

- PostgreSQL is the single source of truth, so throughput and availability depend on it.
- Finished jobs are deleted after 7 days by default, and their idempotency keys become reusable. Change this with `serve -retention`.
- Queues are read in strict priority order, so a busy first queue can starve the later ones.
- A crashed worker's jobs wait for the lease to expire, 30 seconds by default.

## Development

```sh
export TASKQUEUE_DATABASE_URL=postgres://postgres:postgres@127.0.0.1:5432/taskqueue
go test -race ./...
```

Without that variable, the tests that need a database are skipped.
