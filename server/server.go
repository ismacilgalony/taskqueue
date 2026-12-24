package server

import (
	"crypto/sha256"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"

	"github.com/ismacilgalony/taskqueue"
	"github.com/jackc/pgx/v5/pgconn"
)

const maxBody = 1 << 20

//go:embed dashboard.html
var dashboard []byte

type server struct {
	queue *taskqueue.Queue
	log   *slog.Logger
}

type endpoint func(r *http.Request) (int, any, error)

func New(queue *taskqueue.Queue, token string, log *slog.Logger) http.Handler {
	s := &server{queue: queue, log: log}
	api := http.NewServeMux()
	api.Handle("GET /api/overview", s.handle(s.overview))
	api.Handle("POST /api/jobs", s.handle(s.enqueue))
	api.Handle("GET /api/jobs/{id}", s.handle(s.job))
	api.Handle("POST /api/jobs/{id}/retry", s.handle(s.retry))
	api.Handle("PUT /api/schedules/{name}", s.handle(s.saveSchedule))
	api.Handle("DELETE /api/schedules/{name}", s.handle(s.deleteSchedule))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy",
			"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "+
				"connect-src 'self'; frame-ancestors 'none'")
		_, _ = w.Write(dashboard)
	})
	mux.Handle("/api/", authenticate(token, http.NewCrossOriginProtection().Handler(api)))
	return mux
}

func authenticate(token string, next http.Handler) http.Handler {
	if token == "" {
		return next
	}
	want := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *server) handle(next endpoint) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		status, body, err := next(r)
		if err != nil {
			status = statusFor(err)
			message := err.Error()
			if status == http.StatusInternalServerError {
				s.log.Error("request failed", "path", r.URL.Path, "error", err)
				message = "internal error"
			}
			body = map[string]string{"error": message}
		}
		writeJSON(w, status, body)
	})
}

func statusFor(err error) int {
	var database *pgconn.PgError
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, taskqueue.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, taskqueue.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, taskqueue.ErrKeyConflict):
		return http.StatusConflict
	case errors.As(err, &database) && len(database.Code) == 5 && database.Code[:2] == "22":
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	if body == nil {
		w.WriteHeader(status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func decode(r *http.Request, target any) error {
	kind, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if kind != "application/json" {
		return fmt.Errorf("%w: Content-Type must be application/json", taskqueue.ErrInvalid)
	}
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("%w: %w", taskqueue.ErrInvalid, err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: expected one JSON object", taskqueue.ErrInvalid)
	}
	return nil
}

func jobID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: job id must be a number", taskqueue.ErrInvalid)
	}
	return id, nil
}

func (s *server) overview(r *http.Request) (int, any, error) {
	stats, err := s.queue.Stats(r.Context())
	if err != nil {
		return 0, nil, err
	}
	workers, err := s.queue.Workers(r.Context())
	if err != nil {
		return 0, nil, err
	}
	schedules, err := s.queue.Schedules(r.Context())
	if err != nil {
		return 0, nil, err
	}
	dead, err := s.queue.DeadLetters(r.Context(), 50)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, map[string]any{
		"stats": stats, "workers": workers, "schedules": schedules, "dead": dead,
	}, nil
}

func (s *server) enqueue(r *http.Request) (int, any, error) {
	var request taskqueue.NewJob
	if err := decode(r, &request); err != nil {
		return 0, nil, err
	}
	job, created, err := s.queue.Enqueue(r.Context(), request)
	if created {
		return http.StatusCreated, job, err
	}
	return http.StatusOK, job, err
}

func (s *server) job(r *http.Request) (int, any, error) {
	id, err := jobID(r)
	if err != nil {
		return 0, nil, err
	}
	job, err := s.queue.Get(r.Context(), id)
	return http.StatusOK, job, err
}

func (s *server) retry(r *http.Request) (int, any, error) {
	id, err := jobID(r)
	if err != nil {
		return 0, nil, err
	}
	job, err := s.queue.Retry(r.Context(), id)
	return http.StatusOK, job, err
}

func (s *server) saveSchedule(r *http.Request) (int, any, error) {
	var schedule taskqueue.Schedule
	if err := decode(r, &schedule); err != nil {
		return 0, nil, err
	}
	schedule.Name = r.PathValue("name")
	saved, err := s.queue.SaveSchedule(r.Context(), schedule)
	return http.StatusOK, saved, err
}

func (s *server) deleteSchedule(r *http.Request) (int, any, error) {
	return http.StatusNoContent, nil, s.queue.DeleteSchedule(r.Context(), r.PathValue("name"))
}
