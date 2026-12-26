// Package delivery is the outbound side of federation: a queue of activities
// to POST to remote inboxes.
//
//   - Enqueuer puts deliveries on the queue. It is driven by domain events
//     (post.created.v1), builds the Activity and queues one delivery per
//     target inbox.
//   - Worker takes deliveries off the queue, signs and POSTs them, and
//     settles each attempt.
//   - Policy decides what an attempt's result means: delivered, retry after
//     a backoff, or give up.
//
// The queue's rules live here, not in SQL: the store claims, leases and
// writes back what Policy decided.
package delivery

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/pkg/httpsig"
	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// Store is the persistence seam of the delivery queue. Adapters: repo.Repo
// (Postgres) and repo.Memory.
type Store interface {
	// FindLocalPostByID returns repo.ErrNotFound when the post does not
	// exist, is not local, or was deleted.
	FindLocalPostByID(ctx context.Context, id int64) (repo.LocalPost, error)
	// FindLocalActorByUsername returns repo.ErrNotFound for an unknown username.
	FindLocalActorByUsername(ctx context.Context, username string) (repo.LocalActor, error)
	RemoteFollowersOf(ctx context.Context, localActorID int64) ([]repo.DeliveryTarget, error)

	// EnqueueDelivery is idempotent per (ActivityID, TargetInbox).
	EnqueueDelivery(ctx context.Context, d repo.Delivery) error
	// ClaimDeliveries returns up to limit due deliveries. Each one is leased:
	// no other claim returns it until it is settled or lease has passed.
	ClaimDeliveries(ctx context.Context, limit int, lease time.Duration) ([]repo.Delivery, error)
	// SettleDelivery writes an attempt's result. It has no effect on a
	// delivery that already reached a terminal status.
	SettleDelivery(ctx context.Context, id int64, s repo.Settlement) error
}

var (
	_ Store = (*repo.Repo)(nil)
	_ Store = (*repo.Memory)(nil)
)

const (
	settleTimeout = 5 * time.Second
	// leaseMargin is slack on top of the longest an attempt can take, so a
	// slow attempt is never reclaimed while it is still running.
	leaseMargin = 30 * time.Second
	// A remote inbox's response body is of no use to us; read a little so
	// the connection can be reused, and no more.
	maxResponseDrain = 64 << 10
)

// WorkerConfig tunes a Worker.
type WorkerConfig struct {
	UserAgent string
	// MaxAttempts is how many attempts a delivery gets before it is failed.
	MaxAttempts int
	// PollEvery is how often the queue is asked for due deliveries.
	PollEvery time.Duration
	// Timeout bounds one whole attempt: key lookup, request and response.
	Timeout time.Duration
}

// Worker delivers queued activities.
type Worker struct {
	store  Store
	ids    identity.Local
	client *http.Client
	policy Policy
	cfg    WorkerConfig
	log    *zap.Logger
}

// NewWorker returns a Worker that POSTs through transport, the seam to the
// remote servers. In production that is egress.Policy.Transport(): the
// targets are URLs remote servers chose, and the transport is what refuses
// to connect to an address inside our own network. The timeout and the
// redirect policy are the Worker's own.
func NewWorker(store Store, ids identity.Local, transport http.RoundTripper, cfg WorkerConfig, log *zap.Logger) *Worker {
	return &Worker{
		store: store,
		ids:   ids,
		client: &http.Client{
			Transport: transport,
			// Never follow a redirect. net/http would replay a redirected
			// POST as a bodiless GET and a 200 to that would count as
			// delivered; and the signature covers the original host and
			// path only. The 3xx goes to the policy as a retryable result.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		policy: Policy{MaxAttempts: int32(cfg.MaxAttempts)},
		cfg:    cfg,
		log:    log,
	}
}

// lease is how long a claimed delivery stays invisible to other claims: the
// longest an attempt and its settlement can take, plus a margin. It must
// outlast the attempt, or a slow delivery would be claimed and POSTed again
// while still in flight.
func (w *Worker) lease() time.Duration { return w.cfg.Timeout + settleTimeout + leaseMargin }

// Run delivers up to parallel deliveries at a time until ctx is cancelled. It
// then stops claiming, waits for the attempts already in flight (each
// bounded by WorkerConfig.Timeout) and returns ctx.Err().
//
// The queue is asked for work at once, then every PollEvery while it is
// idle. While it is not idle (the last claim filled every free slot, so
// there may be more) the next claim follows as soon as a slot frees:
// throughput is set by parallel and by how fast the remotes answer, not by
// the poll interval.
func (w *Worker) Run(ctx context.Context, parallel int) error {
	t := time.NewTicker(w.cfg.PollEvery)
	defer t.Stop()
	slots := make(chan struct{}, parallel)
	freed := make(chan struct{}, 1) // a slot was released since the last claim
	var inFlight sync.WaitGroup
	defer inFlight.Wait()

	w.log.Info("delivery worker started",
		zap.Int("parallel", parallel),
		zap.Int("max_attempts", w.cfg.MaxAttempts),
	)
	backlog := false // the last claim filled every free slot: there may be more
	for {
		// Claim only what can start right away: a claimed delivery's lease
		// is already running, so it must not sit waiting for a free slot.
		if free := parallel - len(slots); free > 0 && ctx.Err() == nil {
			batch, err := w.store.ClaimDeliveries(ctx, free, w.lease())
			if err != nil && ctx.Err() == nil {
				w.log.Error("claim", zap.Error(err))
			}
			// A failed claim counts as idle, so a broken store is retried
			// at the poll interval and not in a tight loop.
			backlog = err == nil && len(batch) == free
			for _, d := range batch {
				slots <- struct{}{}
				inFlight.Add(1)
				go func() {
					defer inFlight.Done()
					w.deliver(ctx, d)
					<-slots
					select {
					case freed <- struct{}{}:
					default: // a wake-up is already pending
					}
				}()
			}
		}

	wait:
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				break wait
			case <-freed:
				if backlog {
					break wait
				}
			}
		}
	}
}

// deliver makes one attempt and settles it. It is deliberately not cancelled
// by ctx: an attempt that has started is cheaper to finish than to abandon,
// since abandoning it burns the attempt and may leave the remote with a POST
// we then repeat.
func (w *Worker) deliver(ctx context.Context, d repo.Delivery) {
	ctx = context.WithoutCancel(ctx)

	actx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
	result := w.attempt(actx, d)
	cancel()

	s := w.policy.Decide(d.Attempts, result)

	sctx, cancel := context.WithTimeout(ctx, settleTimeout)
	defer cancel()
	if err := w.store.SettleDelivery(sctx, d.ID, s); err != nil {
		// The delivery stays leased and is claimed again when the lease
		// runs out. If this attempt had succeeded the remote sees the
		// activity twice, which it deduplicates by activity id.
		w.log.Error("settle delivery", zap.Int64("id", d.ID), zap.Error(err))
		return
	}
	w.log.Info("delivery attempt",
		zap.String("target", d.TargetInbox),
		zap.String("type", d.ActivityType),
		zap.Int32("attempt", d.Attempts),
		zap.String("status", string(s.Status)),
		zap.Int("http_status", s.HTTPStatus),
		zap.String("error", s.Error),
	)
}

// attempt signs d as its actor and POSTs it to the target inbox.
func (w *Worker) attempt(ctx context.Context, d repo.Delivery) Result {
	username, ok := w.ids.Username(d.ActorURI)
	if !ok {
		return SetupFailed(fmt.Errorf("actor %q is not a local actor", d.ActorURI))
	}
	actor, err := w.store.FindLocalActorByUsername(ctx, username)
	if err != nil {
		return SetupFailed(fmt.Errorf("find actor %q: %w", username, err))
	}
	priv, err := httpsig.ParsePrivateKey(actor.PrivateKeyPEM)
	if err != nil {
		return SetupFailed(fmt.Errorf("parse private key of %q: %w", username, err))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.TargetInbox, bytes.NewReader(d.Body))
	if err != nil {
		return SetupFailed(fmt.Errorf("build request: %w", err))
	}
	req.Header.Set("Content-Type", apub.ContentTypeAS)
	req.Header.Set("User-Agent", w.cfg.UserAgent)
	if err := httpsig.Sign(req, w.ids.KeyID(username), priv, d.Body); err != nil {
		return SetupFailed(fmt.Errorf("sign: %w", err))
	}

	resp, err := w.client.Do(req)
	if err != nil {
		return TransportFailed(err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseDrain))
	return Responded(resp.StatusCode)
}
