package delivery_test

import (
	"errors"
	"testing"
	"time"

	"github.com/kenny0302/plaza/services/federation-svc/internal/delivery"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

func TestPolicyDecide(t *testing.T) {
	const max = 8
	p := delivery.Policy{MaxAttempts: max}
	errNet := errors.New("dial tcp: connection refused")
	errKey := errors.New("find actor: store down")

	cases := []struct {
		name       string
		attempt    int32
		result     delivery.Result
		wantStatus repo.DeliveryStatus
		wantHTTP   int
		wantAfter  time.Duration
	}{
		// Delivered.
		{"200", 1, delivery.Responded(200), repo.DeliverySuccess, 200, 0},
		{"202", 1, delivery.Responded(202), repo.DeliverySuccess, 202, 0},
		{"2xx on the last attempt", max, delivery.Responded(204), repo.DeliverySuccess, 204, 0},

		// Permanent client errors are terminal on the spot, whatever the
		// attempt number: no retry, no waiting for attempts to run out.
		{"400", 1, delivery.Responded(400), repo.DeliveryDropped, 400, 0},
		{"403", 1, delivery.Responded(403), repo.DeliveryDropped, 403, 0},
		{"404", 1, delivery.Responded(404), repo.DeliveryDropped, 404, 0},
		{"410", 1, delivery.Responded(410), repo.DeliveryDropped, 410, 0},
		{"404 on a later attempt", 5, delivery.Responded(404), repo.DeliveryDropped, 404, 0},

		// The 4xx that mean "try again later". 401 is what an inbox (ours
		// included) answers when it could not fetch the sender's key.
		{"401", 1, delivery.Responded(401), repo.DeliveryPending, 401, 30 * time.Second},
		{"401 on the last attempt", max, delivery.Responded(401), repo.DeliveryFailed, 401, 0},
		{"408", 1, delivery.Responded(408), repo.DeliveryPending, 408, 30 * time.Second},
		{"429", 1, delivery.Responded(429), repo.DeliveryPending, 429, 30 * time.Second},

		// Server errors, and anything else that is not an answer.
		{"500", 1, delivery.Responded(500), repo.DeliveryPending, 500, 30 * time.Second},
		{"503", 1, delivery.Responded(503), repo.DeliveryPending, 503, 30 * time.Second},
		{"redirect not followed", 1, delivery.Responded(301), repo.DeliveryPending, 301, 30 * time.Second},
		{"transport error", 1, delivery.TransportFailed(errNet), repo.DeliveryPending, 0, 30 * time.Second},
		{"setup error", 1, delivery.SetupFailed(errKey), repo.DeliveryPending, 0, 30 * time.Second},

		// The documented schedule: 30s, 2m, 8m, 32m, 2h8m, 8h32m, 12h.
		{"backoff after attempt 1", 1, delivery.Responded(503), repo.DeliveryPending, 503, 30 * time.Second},
		{"backoff after attempt 2", 2, delivery.Responded(503), repo.DeliveryPending, 503, 2 * time.Minute},
		{"backoff after attempt 3", 3, delivery.Responded(503), repo.DeliveryPending, 503, 8 * time.Minute},
		{"backoff after attempt 4", 4, delivery.Responded(503), repo.DeliveryPending, 503, 32 * time.Minute},
		{"backoff after attempt 5", 5, delivery.Responded(503), repo.DeliveryPending, 503, 2*time.Hour + 8*time.Minute},
		{"backoff after attempt 6", 6, delivery.Responded(503), repo.DeliveryPending, 503, 8*time.Hour + 32*time.Minute},
		{"backoff after attempt 7 is capped", 7, delivery.Responded(503), repo.DeliveryPending, 503, 12 * time.Hour},

		// Retries exhausted: the last allowed attempt fails instead of retrying.
		{"5xx on the last attempt", max, delivery.Responded(503), repo.DeliveryFailed, 503, 0},
		{"429 on the last attempt", max, delivery.Responded(429), repo.DeliveryFailed, 429, 0},
		{"transport error on the last attempt", max, delivery.TransportFailed(errNet), repo.DeliveryFailed, 0, 0},
		{"setup error on the last attempt", max, delivery.SetupFailed(errKey), repo.DeliveryFailed, 0, 0},
		{"past the last attempt", max + 1, delivery.Responded(503), repo.DeliveryFailed, 503, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := p.Decide(tc.attempt, tc.result)
			if got.Status != tc.wantStatus {
				t.Errorf("status = %q, want %q", got.Status, tc.wantStatus)
			}
			if got.HTTPStatus != tc.wantHTTP {
				t.Errorf("http status = %d, want %d", got.HTTPStatus, tc.wantHTTP)
			}
			if got.RetryAfter != tc.wantAfter {
				t.Errorf("retry after = %v, want %v", got.RetryAfter, tc.wantAfter)
			}
			if failed := got.Status != repo.DeliverySuccess; failed != (got.Error != "") {
				t.Errorf("error = %q for status %q", got.Error, got.Status)
			}
		})
	}
}

func TestBackoffNeverExceedsCap(t *testing.T) {
	for attempt := int32(1); attempt <= 100; attempt++ {
		if d := delivery.Backoff(attempt); d <= 0 || d > 12*time.Hour {
			t.Fatalf("Backoff(%d) = %v", attempt, d)
		}
	}
}
