package taskqueue

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const writeTimeout = 10 * time.Second

var (
	errShutdown = errors.New("worker is shutting down")
	errTimeout  = errors.New("job timed out")
)

type Effect func(ctx context.Context, tx pgx.Tx) error

type Handler func(ctx context.Context, job Job) (Effect, error)

type permanentError struct{ error }

func (e permanentError) Unwrap() error { return e.error }

func Permanent(err error) error {
	return permanentError{err}
}

type Options struct {
	Queues      []string
	Concurrency int
	Lease       time.Duration
	Poll        time.Duration
	Timeout     time.Duration
	Grace       time.Duration
	Backoff     Backoff
	Logger      *slog.Logger
}

type lease struct {
	id    int64
	token int64
}

type Worker struct {
	id       string
	queue    *Queue
	options  Options
	handlers map[string]Handler

	mu      sync.Mutex
	running map[lease]context.CancelCauseFunc
}

func NewWorker(queue *Queue, options Options) *Worker {
	if len(options.Queues) == 0 {
		options.Queues = []string{DefaultQueue}
	}
	if options.Concurrency < 1 {
		options.Concurrency = 10
	}
	setDefault(&options.Lease, 30*time.Second)
	setDefault(&options.Poll, 200*time.Millisecond)
	setDefault(&options.Timeout, 5*time.Minute)
	setDefault(&options.Grace, 20*time.Second)
	setDefault(&options.Backoff.Base, time.Second)
	setDefault(&options.Backoff.Max, time.Hour)
	if options.Logger == nil {
		options.Logger = slog.Default()
	}
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	return &Worker{
		id:       fmt.Sprintf("%s-%d-%s", host, os.Getpid(), rand.Text()[:8]),
		queue:    queue,
		options:  options,
		handlers: map[string]Handler{},
		running:  map[lease]context.CancelCauseFunc{},
	}
}

func setDefault(value *time.Duration, fallback time.Duration) {
	if *value <= 0 {
		*value = fallback
	}
}

func (w *Worker) Handle(kind string, handler Handler) {
	w.handlers[kind] = handler
}

func (j Job) lease() lease {
	return lease{id: j.ID, token: j.leaseToken}
}

func (w *Worker) ID() string {
	return w.id
}

func (w *Worker) kinds() []string {
	return slices.Collect(maps.Keys(w.handlers))
}

func (w *Worker) Run(ctx context.Context) error {
	if len(w.handlers) == 0 {
		return errors.New("register at least one handler before running a worker")
	}
	base, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	if err := w.beat(base); err != nil {
		return fmt.Errorf("register worker: %w", err)
	}

	var upkeep, jobs sync.WaitGroup
	upkeep.Go(func() { w.keepLeases(base) })
	upkeep.Go(func() { w.reapLoop(base) })
	w.dispatch(ctx, base, &jobs)

	finished := make(chan struct{})
	go func() {
		jobs.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(w.options.Grace):
		w.cancelAll(errShutdown)
		select {
		case <-finished:
		case <-time.After(writeTimeout):
			w.options.Logger.Warn("some jobs ignored cancellation, their leases will expire")
		}
	}
	stop()
	upkeep.Wait()
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancel()
	return w.queue.unregister(cleanup, w.id)
}

func (w *Worker) dispatch(ctx, base context.Context, jobs *sync.WaitGroup) {
	slots := make(chan struct{}, w.options.Concurrency)
	for {
		select {
		case <-ctx.Done():
			return
		case slots <- struct{}{}:
		}
		free := 1
		for free < w.options.Concurrency && tryAcquire(slots) {
			free++
		}
		claimed := w.claim(base, free)
		for _, job := range claimed {
			run := w.track(base, job)
			jobs.Go(func() {
				defer func() { <-slots }()
				defer w.untrack(job.lease())
				w.execute(run, base, job)
			})
		}
		for range free - len(claimed) {
			<-slots
		}
		if len(claimed) < free {
			pause(ctx, w.options.Poll)
		}
	}
}

func tryAcquire(slots chan struct{}) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func pause(ctx context.Context, duration time.Duration) {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (w *Worker) claim(base context.Context, limit int) []Job {
	ctx, cancel := context.WithTimeout(base, min(writeTimeout, w.options.Lease))
	defer cancel()
	var claimed []Job
	for _, queue := range w.options.Queues {
		jobs, err := w.queue.claim(ctx, w, queue, limit-len(claimed))
		if err != nil {
			w.options.Logger.Error("claim failed", "queue", queue, "error", err)
			return claimed
		}
		claimed = append(claimed, jobs...)
		if len(claimed) == limit {
			break
		}
	}
	return claimed
}

func (w *Worker) track(base context.Context, job Job) context.Context {
	ctx, cancel := context.WithCancelCause(base)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.running[job.lease()] = cancel
	return ctx
}

func (w *Worker) untrack(l lease) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.running[l](nil)
	delete(w.running, l)
}

func (w *Worker) cancelAll(cause error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, cancel := range w.running {
		cancel(cause)
	}
}

func (w *Worker) execute(ctx, base context.Context, job Job) {
	log := w.options.Logger.With("job", job.ID, "kind", job.Kind, "attempt", job.Attempt)
	limited, cancel := context.WithTimeoutCause(ctx, w.options.Timeout, errTimeout)
	defer cancel()
	effect, err := w.call(limited, job)
	cause := context.Cause(limited)

	write, stop := context.WithTimeout(base, writeTimeout)
	defer stop()
	if err == nil && !errors.Is(cause, ErrLeaseLost) {
		err = w.queue.complete(write, job, effect)
		if err == nil {
			return
		}
	}
	switch {
	case errors.Is(cause, ErrLeaseLost), errors.Is(err, ErrLeaseLost):
		log.Warn("lease lost, result discarded")
		return
	case errors.Is(cause, errShutdown):
		err = w.queue.release(write, job)
	default:
		if errors.Is(cause, errTimeout) {
			err = errTimeout
		}
		var permanent permanentError
		log.Warn("job failed", "error", err)
		err = w.queue.fail(write, job, err, errors.As(err, &permanent),
			w.options.Backoff.Delay(job.Attempt))
	}
	if err != nil {
		log.Error("could not record the result, the lease will expire", "error", err)
	}
}

func (w *Worker) call(ctx context.Context, job Job) (effect Effect, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("panic: %v", value)
		}
	}()
	return w.handlers[job.Kind](ctx, job)
}

func (w *Worker) beat(ctx context.Context) error {
	w.mu.Lock()
	leases := slices.Collect(maps.Keys(w.running))
	w.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, w.options.Lease/3)
	defer cancel()
	held, err := w.queue.heartbeat(ctx, w, leases)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, l := range leases {
		if cancel, ok := w.running[l]; ok && !held[l] {
			cancel(ErrLeaseLost)
		}
	}
	return nil
}

func (w *Worker) keepLeases(ctx context.Context) {
	ticker := time.NewTicker(w.options.Lease / 3)
	defer ticker.Stop()
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		started := time.Now()
		err := w.beat(ctx)
		if err == nil {
			last = started
			continue
		}
		if ctx.Err() != nil {
			return
		}
		w.options.Logger.Error("heartbeat failed", "error", err)
		if time.Since(last) >= w.options.Lease {
			w.cancelAll(ErrLeaseLost)
		}
	}
}

func (w *Worker) reapLoop(ctx context.Context) {
	ticker := time.NewTicker(w.options.Lease / 2)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		recovered, err := w.queue.Reap(ctx)
		if err != nil && ctx.Err() == nil {
			w.options.Logger.Error("reaping failed", "error", err)
		}
		if recovered > 0 {
			w.options.Logger.Info("recovered jobs from stopped workers", "count", recovered)
		}
	}
}
