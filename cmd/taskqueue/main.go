package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ismacilgalony/taskqueue"
	"github.com/ismacilgalony/taskqueue/server"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	databaseVariable = "TASKQUEUE_DATABASE_URL"
	defaultDatabase  = "postgres://postgres:postgres@127.0.0.1:5432/taskqueue"
	usage            = `Usage: taskqueue COMMAND [flags]

Commands:
  serve    run the API, dashboard and scheduler
  worker   run a worker with the demo handlers
  chaos    kill workers at random and verify that no job is lost or applied twice

Set ` + databaseVariable + ` to choose the PostgreSQL database.
`
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	commands := map[string]func(context.Context, []string) error{
		"serve": serve, "worker": work, "chaos": chaos,
	}
	command, ok := commands[os.Args[1]]
	if !ok {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := command(ctx, os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func databaseURL() string {
	if url := os.Getenv(databaseVariable); url != "" {
		return url
	}
	return defaultDatabase
}

func connect(ctx context.Context, url string, connections int) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if connections > 0 {
		config.MaxConns = int32(connections)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	return pool, nil
}

func open(ctx context.Context, connections int) (*taskqueue.Queue, *pgxpool.Pool, error) {
	pool, err := connect(ctx, databaseURL(), connections)
	if err != nil {
		return nil, nil, err
	}
	queue := taskqueue.New(pool)
	if err := queue.Migrate(ctx); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("create tables: %w", err)
	}
	return queue, pool, nil
}

func isLoopback(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

func serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ExitOnError)
	address := flags.String("addr", "127.0.0.1:8080", "address to listen on")
	retention := flags.Duration("retention", 7*24*time.Hour, "how long to keep finished jobs")
	_ = flags.Parse(args)
	token := os.Getenv("TASKQUEUE_TOKEN")
	if token == "" && !isLoopback(*address) {
		return errors.New("set TASKQUEUE_TOKEN before listening on a public address")
	}
	queue, pool, err := open(ctx, 0)
	if err != nil {
		return err
	}
	defer pool.Close()
	go queue.RunScheduler(ctx, slog.Default())
	go prune(ctx, queue, *retention)

	web := &http.Server{
		Addr:              *address,
		Handler:           server.New(queue, token, slog.Default()),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       time.Minute,
	}
	failed := make(chan error, 1)
	go func() { failed <- web.ListenAndServe() }()
	slog.Info("serving", "address", "http://"+*address)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	closing, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return web.Shutdown(closing)
}

func prune(ctx context.Context, queue *taskqueue.Queue, retention time.Duration) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		if _, err := queue.Prune(ctx, retention); err != nil && ctx.Err() == nil {
			slog.Error("pruning failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func work(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("worker", flag.ExitOnError)
	queues := flags.String("queues", taskqueue.DefaultQueue, "queues to read, highest priority first")
	concurrency := flags.Int("concurrency", 10, "jobs to run at once")
	connections := flags.Int("connections", 8, "database connections")
	lease := flags.Duration("lease", 30*time.Second, "how long a silent worker keeps its jobs")
	poll := flags.Duration("poll", 200*time.Millisecond, "wait between checks when idle")
	timeout := flags.Duration("timeout", 5*time.Minute, "time limit for one attempt")
	backoff := flags.Duration("backoff", time.Second, "delay before the first retry")
	verbose := flags.Bool("verbose", true, "log job failures")
	_ = flags.Parse(args)

	queue, pool, err := open(ctx, *connections)
	if err != nil {
		return err
	}
	defer pool.Close()
	log := slog.Default()
	if !*verbose {
		log = slog.New(slog.DiscardHandler)
	}
	worker := taskqueue.NewWorker(queue, taskqueue.Options{
		Queues:      strings.Split(*queues, ","),
		Concurrency: *concurrency,
		Lease:       *lease,
		Poll:        *poll,
		Timeout:     *timeout,
		Backoff:     taskqueue.Backoff{Base: *backoff},
		Logger:      log,
	})
	registerDemo(worker)
	log.Info("worker started", "id", worker.ID())
	return worker.Run(ctx)
}
