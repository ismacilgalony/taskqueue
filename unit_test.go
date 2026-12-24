package taskqueue_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ismacilgalony/taskqueue"
)

func TestBackoffGrowsAndStaysBounded(t *testing.T) {
	backoff := taskqueue.Backoff{Base: time.Second, Max: time.Minute}
	for attempt, ceiling := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 5: 16 * time.Second, 7: time.Minute, 1000: time.Minute,
	} {
		for range 100 {
			if delay := backoff.Delay(attempt); delay < ceiling/2 || delay > ceiling {
				t.Fatalf("attempt %d waited %s, want between %s and %s", attempt, delay, ceiling/2, ceiling)
			}
		}
	}
}

func TestScheduleNextUsesTimezone(t *testing.T) {
	schedule := taskqueue.Schedule{Cron: "0 9 * * *", Timezone: "America/Phoenix"}
	next, err := schedule.Next(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, 1, 1, 16, 0, 0, 0, time.UTC); !next.Equal(want) {
		t.Fatalf("got %s, want %s", next, want)
	}
}

func TestInvalidSchedules(t *testing.T) {
	for _, schedule := range []taskqueue.Schedule{
		{Cron: "nope", Timezone: "UTC"},
		{Cron: "TZ=", Timezone: "UTC"},
		{Cron: "0 0 31 2 *", Timezone: "UTC"},
		{Cron: "* * * * *", Timezone: "Mars/Base"},
	} {
		if _, err := schedule.Next(time.Now()); !errors.Is(err, taskqueue.ErrInvalid) {
			t.Errorf("%+v returned %v", schedule, err)
		}
	}
}
