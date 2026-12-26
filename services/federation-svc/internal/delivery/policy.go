package delivery

import (
	"fmt"
	"net/http"
	"time"

	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// Result is what happened in one delivery attempt. Build one with Responded,
// TransportFailed or SetupFailed.
type Result struct {
	kind   resultKind
	status int
	err    error
}

type resultKind int

const (
	responded resultKind = iota
	transportFailed
	setupFailed
)

// Responded: the target inbox answered with an HTTP status.
func Responded(status int) Result { return Result{kind: responded, status: status} }

// TransportFailed: the request was sent (or tried) and no response came
// back: DNS, connect, TLS, timeout.
func TransportFailed(err error) Result { return Result{kind: transportFailed, err: err} }

// SetupFailed: the attempt failed on our side before anything was sent:
// the signing key could not be loaded, or the request could not be built or
// signed.
func SetupFailed(err error) Result { return Result{kind: setupFailed, err: err} }

const (
	backoffBase = 30 * time.Second
	backoffCap  = 12 * time.Hour
)

// Policy is the whole retry state machine of the delivery queue, as one
// pure decision. The store only writes down what Decide returns.
type Policy struct {
	// MaxAttempts is how many attempts a delivery gets before it is failed.
	MaxAttempts int32
}

// Decide maps the result of attempt number attempt (1 for the first) to the
// delivery's next state:
//
//	2xx                     success
//	4xx except 401, 408     dropped: the inbox refused this activity for
//	and 429                 good (gone, forbidden, malformed), so sending
//	                        it again can only repeat the answer
//	401, 408, 429, 5xx,     retry. 401 is on this side because of what it
//	other                   means between servers: "I could not establish
//	                        your key just now", typically because the
//	                        receiver failed to fetch our actor document.
//	                        Our own inbox answers that way, and Mastodon
//	                        retries it too.
//	transport error         retry
//	setup error             retry: it never left this process, the cause may
//	                        be a store outage, and backing off costs nothing
//
// A retry waits Backoff(attempt). When attempt was the last one allowed, the
// retry becomes failed instead.
func (p Policy) Decide(attempt int32, r Result) repo.Settlement {
	switch r.kind {
	case responded:
		switch {
		case r.status >= 200 && r.status < 300:
			return repo.Settlement{Status: repo.DeliverySuccess, HTTPStatus: r.status}
		case r.status >= 400 && r.status < 500 && !retryableClientError(r.status):
			return repo.Settlement{
				Status:     repo.DeliveryDropped,
				HTTPStatus: r.status,
				Error:      fmt.Sprintf("permanent error: HTTP %d", r.status),
			}
		}
		return p.retry(attempt, r.status, fmt.Sprintf("HTTP %d", r.status))
	case transportFailed:
		return p.retry(attempt, 0, "transport: "+r.err.Error())
	default:
		return p.retry(attempt, 0, "setup: "+r.err.Error())
	}
}

func retryableClientError(status int) bool {
	return status == http.StatusUnauthorized ||
		status == http.StatusRequestTimeout ||
		status == http.StatusTooManyRequests
}

func (p Policy) retry(attempt int32, httpStatus int, reason string) repo.Settlement {
	if attempt >= p.MaxAttempts {
		return repo.Settlement{
			Status:     repo.DeliveryFailed,
			HTTPStatus: httpStatus,
			Error:      fmt.Sprintf("gave up after %d attempts: %s", attempt, reason),
		}
	}
	return repo.Settlement{
		Status:     repo.DeliveryPending,
		HTTPStatus: httpStatus,
		Error:      reason,
		RetryAfter: Backoff(attempt),
	}
}

// Backoff is the wait after failed attempt number attempt (1 for the first)
// before the next one: 30s, 2m, 8m, 32m, 2h8m, 8h32m, then 12h for every
// later attempt.
func Backoff(attempt int32) time.Duration {
	d := backoffBase
	for i := int32(1); i < attempt; i++ {
		d *= 4
		if d >= backoffCap {
			return backoffCap
		}
	}
	return d
}
