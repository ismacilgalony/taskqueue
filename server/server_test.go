package server_test

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/ismacilgalony/taskqueue"
	"github.com/ismacilgalony/taskqueue/server"
	"github.com/jackc/pgx/v5/pgxpool"
)

func handler(t *testing.T) http.Handler {
	t.Helper()
	url := os.Getenv("TASKQUEUE_DATABASE_URL")
	if url == "" {
		t.Skip("set TASKQUEUE_DATABASE_URL to run database tests")
	}
	ctx := context.Background()
	schema := "test_" + strings.ToLower(rand.Text()[:12])
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
		pool.Close()
	})
	queue := taskqueue.New(pool)
	if err := queue.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return server.New(queue, "secret", slog.New(slog.DiscardHandler))
}

func TestAPI(t *testing.T) {
	api := handler(t)
	const key = `{"kind":"test","idempotency_key":"k"`
	for _, test := range []struct {
		name, method, path, body string
		status                   int
		contains                 string
	}{
		{"dashboard", "GET", "/", "", 200, "Task Queue"},
		{"create", "POST", "/api/jobs", key + "}", 201, `"state":"pending"`},
		{"repeat", "POST", "/api/jobs", key + "}", 200, `"id":1`},
		{"key conflict", "POST", "/api/jobs", key + `,"payload":[1]}`, 409, "already used"},
		{"missing kind", "POST", "/api/jobs", "{}", 400, "kind is required"},
		{"unknown field", "POST", "/api/jobs", `{"kindd":"x"}`, 400, "unknown field"},
		{"null byte", "POST", "/api/jobs", `{"kind":"x","payload":"\u0000"}`, 400, "error"},
		{"too large", "POST", "/api/jobs", `{"kind":"` + strings.Repeat("x", 1<<20) + `"}`, 413, "error"},
		{"get", "GET", "/api/jobs/1", "", 200, `"kind":"test"`},
		{"get missing", "GET", "/api/jobs/99", "", 404, "not found"},
		{"retry live job", "POST", "/api/jobs/1/retry", "", 404, "not found"},
		{"schedule", "PUT", "/api/schedules/daily", `{"cron":"0 9 * * *","kind":"test"}`, 200, `"timezone":"UTC"`},
		{"bad schedule", "PUT", "/api/schedules/daily", `{"cron":"x","kind":"test"}`, 400, "cron"},
		{"overview", "GET", "/api/overview", "", 200, `"pending":1`},
		{"delete schedule", "DELETE", "/api/schedules/daily", "", 204, ""},
	} {
		request := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
		request.Header.Set("Authorization", "Bearer secret")
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		api.ServeHTTP(response, request)
		body, _ := io.ReadAll(response.Body)
		if response.Code != test.status || !strings.Contains(string(body), test.contains) {
			t.Errorf("%s: got %d %s", test.name, response.Code, body)
		}
	}
}

func TestAPIRejectsStrangers(t *testing.T) {
	api := handler(t)
	request := httptest.NewRequest("GET", "/api/overview", nil)
	response := httptest.NewRecorder()
	api.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Errorf("missing token returned %d", response.Code)
	}
	request = httptest.NewRequest("POST", "/api/jobs/1/retry", nil)
	request.Header.Set("Authorization", "Bearer secret")
	request.Header.Set("Sec-Fetch-Site", "cross-site")
	response = httptest.NewRecorder()
	api.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden {
		t.Errorf("cross-site request returned %d", response.Code)
	}
}
