package events

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

// Emit records evt in the transactional outbox inside tx, so the event commits
// or rolls back together with the caller's domain write. The Relay publishes
// it to JetStream afterwards.
//
// The caller owns tx. Emit fills in the event's envelope.
func Emit(ctx context.Context, tx pgx.Tx, evt Event) error {
	stamp(evt, time.Now())
	body, err := marshal(evt)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (event_type, payload, status, attempts, next_retry_at)
		VALUES ($1, $2, 'pending', 0, now())`,
		evt.Subject(), body,
	); err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}
	return nil
}

// Relay polls the outbox table and publishes pending rows to JetStream.
//
// Every service that emits events runs one against the shared table. Rows are
// claimed with FOR UPDATE SKIP LOCKED inside a transaction that stays open
// until the batch is published and marked, so concurrent relays skip each
// other's rows instead of publishing them twice. A crash between publish and
// commit republishes the row; JetStream drops it on the "outbox-<id>" message
// id while it is inside the stream's duplicate window.
type Relay struct {
	store      outboxStore
	js         jetstream.JetStream
	log        *zap.Logger
	pollEvery  time.Duration
	batchSize  int32
	maxAttempt int32
}

type RelayOption func(*Relay)

func WithPollInterval(d time.Duration) RelayOption { return func(r *Relay) { r.pollEvery = d } }
func WithBatchSize(n int32) RelayOption            { return func(r *Relay) { r.batchSize = n } }
func WithMaxAttempts(n int32) RelayOption          { return func(r *Relay) { r.maxAttempt = n } }

func NewRelay(pool *pgxpool.Pool, js jetstream.JetStream, log *zap.Logger, opts ...RelayOption) *Relay {
	return newRelay(pgOutbox{pool: pool}, js, log, opts...)
}

func newRelay(store outboxStore, js jetstream.JetStream, log *zap.Logger, opts ...RelayOption) *Relay {
	r := &Relay{
		store:      store,
		js:         js,
		log:        log,
		pollEvery:  500 * time.Millisecond,
		batchSize:  100,
		maxAttempt: 10,
	}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Run drives the polling loop until ctx is cancelled, then returns nil.
func (r *Relay) Run(ctx context.Context) error {
	t := time.NewTicker(r.pollEvery)
	defer t.Stop()
	r.log.Info("outbox relay started",
		zap.Duration("poll_every", r.pollEvery),
		zap.Int32("batch", r.batchSize),
	)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if err := r.drainOnce(ctx); err != nil && ctx.Err() == nil {
				r.log.Error("outbox drain", zap.Error(err))
			}
		}
	}
}

// settleTimeout bounds recording the outcome of a batch once the relay has
// been told to stop.
const settleTimeout = 5 * time.Second

// drainOnce publishes one batch. Everything it writes commits together; on
// any store error the batch rolls back and is retried on the next poll, where
// the message id keeps the broker from storing a row twice (as long as that
// happens within the stream's duplicate window, see streams.go).
func (r *Relay) drainOnce(ctx context.Context) error {
	batch, err := r.store.claim(ctx, r.batchSize)
	if err != nil {
		return err
	}
	// Rows that were published are recorded as such even when ctx ends in the
	// middle of the batch. Otherwise stopping the relay would roll all of
	// them back, to be published again by whoever runs next.
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	// Rollback after a successful commit is a no-op.
	defer batch.rollback(context.WithoutCancel(ctx))

	for _, p := range batch.rows() {
		_, pubErr := r.js.Publish(ctx, p.EventType, p.Payload,
			jetstream.WithMsgID(fmt.Sprintf("outbox-%d", p.ID)),
		)
		if pubErr != nil {
			if ctx.Err() != nil {
				// The relay is stopping, which says nothing about the row
				// or the broker: leave it pending and charge no attempt.
				break
			}
			attempts := p.Attempts + 1
			if err := batch.markFailed(settle, p.ID, attempts, attempts >= r.maxAttempt, publishRetryDelay(attempts), pubErr.Error()); err != nil {
				return err
			}
			// A failed publish is most often the broker being unreachable.
			// Stop here rather than hold the row locks while every remaining
			// row times out too; they stay pending for the next poll.
			break
		}
		if err := batch.markPublished(settle, p.ID); err != nil {
			return err
		}
	}
	return batch.commit(settle)
}

// publishRetryDelay is the wait before publish attempt number attempts+1:
// exponential (2s, 4s, 8s, ...) and capped at 5 minutes.
func publishRetryDelay(attempts int32) time.Duration {
	return time.Duration(math.Min(math.Pow(2, float64(attempts)), 300)) * time.Second
}

type pendingRow struct {
	ID        int64
	EventType string
	Payload   []byte
	Attempts  int32
}

// outboxStore is the relay's view of the outbox table. Postgres is the
// production adapter; tests use an in-memory one.
type outboxStore interface {
	// claim returns up to limit rows that are due, oldest first, held so that
	// no other claim returns them until the batch commits or rolls back.
	claim(ctx context.Context, limit int32) (outboxBatch, error)
}

type outboxBatch interface {
	rows() []pendingRow
	markPublished(ctx context.Context, id int64) error
	// markFailed records a failed publish attempt. The row becomes due again
	// after delay, unless exhausted, in which case it is never retried.
	markFailed(ctx context.Context, id int64, attempts int32, exhausted bool, delay time.Duration, reason string) error
	commit(ctx context.Context) error
	rollback(ctx context.Context)
}

type pgOutbox struct{ pool *pgxpool.Pool }

func (o pgOutbox) claim(ctx context.Context, limit int32) (outboxBatch, error) {
	tx, err := o.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	// The row locks live as long as tx, which is what makes SKIP LOCKED keep
	// other relays off this batch. No test runs this against Postgres: the
	// relay's tests use an in-memory store.
	rows, err := tx.Query(ctx, `
		SELECT id, event_type, payload, attempts
		  FROM outbox
		 WHERE status = 'pending' AND next_retry_at <= now()
		 ORDER BY id
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`,
		limit,
	)
	if err == nil {
		var pending []pendingRow
		if pending, err = pgx.CollectRows(rows, pgx.RowToStructByPos[pendingRow]); err == nil {
			return &pgOutboxBatch{tx: tx, pending: pending}, nil
		}
	}
	_ = tx.Rollback(context.WithoutCancel(ctx))
	return nil, fmt.Errorf("select pending: %w", err)
}

type pgOutboxBatch struct {
	tx      pgx.Tx
	pending []pendingRow
}

func (b *pgOutboxBatch) rows() []pendingRow { return b.pending }

func (b *pgOutboxBatch) markPublished(ctx context.Context, id int64) error {
	if _, err := b.tx.Exec(ctx, `
		UPDATE outbox
		   SET status='published', published_at=now()
		 WHERE id=$1`, id); err != nil {
		return fmt.Errorf("mark published %d: %w", id, err)
	}
	return nil
}

func (b *pgOutboxBatch) markFailed(ctx context.Context, id int64, attempts int32, exhausted bool, delay time.Duration, reason string) error {
	status := "pending"
	if exhausted {
		status = "failed"
	}
	if _, err := b.tx.Exec(ctx, `
		UPDATE outbox
		   SET status=$2,
		       attempts=$3,
		       next_retry_at=now() + $4::interval,
		       last_error=$5
		 WHERE id=$1`,
		id, status, attempts, fmt.Sprintf("%d seconds", int(delay.Seconds())), reason,
	); err != nil {
		return fmt.Errorf("mark failed %d: %w", id, err)
	}
	return nil
}

func (b *pgOutboxBatch) commit(ctx context.Context) error {
	if err := b.tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

func (b *pgOutboxBatch) rollback(ctx context.Context) { _ = b.tx.Rollback(ctx) }
