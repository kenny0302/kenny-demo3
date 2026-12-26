package events

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
)

// memOutbox is the in-memory outbox adapter. A claim holds the rows it
// returned until the batch commits or rolls back, like the row locks do.
type memOutbox struct {
	mu          sync.Mutex
	now         time.Time
	rows        []*memRow
	failCommits int // the next n commits fail, as a crash before commit would
	// afterMarkPublished, if set, runs each time a row is marked published.
	afterMarkPublished func()
}

type memRow struct {
	pendingRow
	status    string // pending | published | failed
	dueAt     time.Time
	lastError string
	held      bool
}

func newMemOutbox() *memOutbox {
	return &memOutbox{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

// add appends a pending row, as Emit does, and returns its id.
func (o *memOutbox) add(subject string, payload string) int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	id := int64(len(o.rows) + 1)
	o.rows = append(o.rows, &memRow{
		pendingRow: pendingRow{ID: id, EventType: subject, Payload: []byte(payload)},
		status:     "pending",
		dueAt:      o.now,
	})
	return id
}

func (o *memOutbox) advance(d time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.now = o.now.Add(d)
}

func (o *memOutbox) row(id int64) memRow {
	o.mu.Lock()
	defer o.mu.Unlock()
	return *o.rows[id-1]
}

func (o *memOutbox) claim(_ context.Context, limit int32) (outboxBatch, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	b := &memBatch{o: o, staged: map[int64]memRow{}}
	for _, r := range o.rows {
		if int32(len(b.claimed)) == limit {
			break
		}
		if r.status == "pending" && !r.dueAt.After(o.now) && !r.held {
			r.held = true
			b.claimed = append(b.claimed, r)
		}
	}
	return b, nil
}

type memBatch struct {
	o       *memOutbox
	claimed []*memRow
	staged  map[int64]memRow // writes, applied on commit
	done    bool
}

func (b *memBatch) rows() []pendingRow {
	out := make([]pendingRow, len(b.claimed))
	for i, r := range b.claimed {
		out[i] = r.pendingRow
	}
	return out
}

func (b *memBatch) current(id int64) memRow {
	if r, ok := b.staged[id]; ok {
		return r
	}
	return *b.o.rows[id-1]
}

func (b *memBatch) markPublished(ctx context.Context, id int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.o.mu.Lock()
	defer b.o.mu.Unlock()
	r := b.current(id)
	r.status = "published"
	b.staged[id] = r
	if b.o.afterMarkPublished != nil {
		b.o.afterMarkPublished()
	}
	return nil
}

func (b *memBatch) markFailed(ctx context.Context, id int64, attempts int32, exhausted bool, delay time.Duration, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.o.mu.Lock()
	defer b.o.mu.Unlock()
	r := b.current(id)
	r.Attempts, r.lastError, r.dueAt = attempts, reason, b.o.now.Add(delay)
	if exhausted {
		r.status = "failed"
	}
	b.staged[id] = r
	return nil
}

func (b *memBatch) commit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.o.mu.Lock()
	defer b.o.mu.Unlock()
	if b.o.failCommits > 0 {
		b.o.failCommits--
		return errors.New("connection lost before commit")
	}
	for id, r := range b.staged {
		*b.o.rows[id-1] = r
	}
	b.release()
	return nil
}

func (b *memBatch) rollback(context.Context) {
	b.o.mu.Lock()
	defer b.o.mu.Unlock()
	b.release()
}

func (b *memBatch) release() {
	if b.done {
		return
	}
	b.done = true
	for _, r := range b.claimed {
		r.held = false
	}
}

func streamMsgs(t *testing.T, r *Relay, stream string) uint64 {
	t.Helper()
	s, err := r.js.Stream(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	info, err := s.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

func newTestRelay(t *testing.T, store outboxStore, opts ...RelayOption) *Relay {
	t.Helper()
	js := startJetStream(t)
	if err := EnsureStreams(context.Background(), js); err != nil {
		t.Fatal(err)
	}
	return newRelay(store, js, zap.NewNop(), opts...)
}

func TestRelay_PublishesPendingRowsToTheirSubjectsAndMarksThemPublished(t *testing.T) {
	store := newMemOutbox()
	first := store.add(SubjectPostCreated, `{"post":{"id":1}}`)
	second := store.add(SubjectFollowed, `{"follower_id":7}`)
	relay := newTestRelay(t, store)

	var posts, follows []int64
	var mu sync.Mutex
	router := NewRouter(zap.NewNop())
	Handle(router, func(_ context.Context, e PostCreated) error {
		mu.Lock()
		defer mu.Unlock()
		posts = append(posts, e.Post.ID)
		return nil
	})
	Handle(router, func(_ context.Context, e Followed) error {
		mu.Lock()
		defer mu.Unlock()
		follows = append(follows, e.FollowerID)
		return nil
	})
	runRouter(t, router, relay.js, "test-relay")

	if err := relay.drainOnce(context.Background()); err != nil {
		t.Fatalf("drainOnce: %v", err)
	}

	for _, id := range []int64{first, second} {
		if got := store.row(id).status; got != "published" {
			t.Errorf("row %d status = %q, want published", id, got)
		}
	}
	waitFor(t, "both events to reach their handlers", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(posts) == 1 && len(follows) == 1
	})
	if posts[0] != 1 || follows[0] != 7 {
		t.Errorf("handlers got posts=%v follows=%v", posts, follows)
	}

	// A second pass finds nothing left to do.
	if err := relay.drainOnce(context.Background()); err != nil {
		t.Fatalf("second drainOnce: %v", err)
	}
	if got := streamMsgs(t, relay, StreamEvents); got != 2 {
		t.Errorf("stream holds %d messages, want 2", got)
	}
}

func TestRelay_FailedPublishBacksOffAndLeavesTheRestOfTheBatchPending(t *testing.T) {
	store := newMemOutbox()
	// No stream carries this subject, so JetStream refuses the publish.
	bad := store.add("unrouted.thing.v1", `{}`)
	good := store.add(SubjectPostCreated, `{"post":{"id":1}}`)
	relay := newTestRelay(t, store)

	if err := relay.drainOnce(context.Background()); err != nil {
		t.Fatalf("drainOnce: %v", err)
	}

	r := store.row(bad)
	if r.status != "pending" || r.Attempts != 1 || r.lastError == "" {
		t.Errorf("failed row = %+v, want pending with attempts=1 and an error recorded", r)
	}
	if wait := r.dueAt.Sub(store.now); wait != 2*time.Second {
		t.Errorf("first retry is due in %v, want 2s", wait)
	}
	if got := store.row(good); got.status != "pending" || got.Attempts != 0 {
		t.Errorf("row after the failure = %+v, want it untouched for the next poll", got)
	}

	// The failed row is backing off, so the next poll reaches the good one.
	if err := relay.drainOnce(context.Background()); err != nil {
		t.Fatalf("second drainOnce: %v", err)
	}
	if got := store.row(good).status; got != "published" {
		t.Errorf("good row status = %q, want published once the bad row is backing off", got)
	}
	if got := store.row(bad).Attempts; got != 1 {
		t.Errorf("bad row attempts = %d, want 1: it is not due yet", got)
	}
}

func TestRelay_GivesUpAfterMaxAttempts(t *testing.T) {
	store := newMemOutbox()
	bad := store.add("unrouted.thing.v1", `{}`)
	relay := newTestRelay(t, store, WithMaxAttempts(3))

	for i := 0; i < 5; i++ {
		if err := relay.drainOnce(context.Background()); err != nil {
			t.Fatalf("drainOnce %d: %v", i+1, err)
		}
		store.advance(10 * time.Minute)
	}

	if r := store.row(bad); r.status != "failed" || r.Attempts != 3 {
		t.Errorf("row = status %q attempts %d, want failed after exactly 3 attempts", r.status, r.Attempts)
	}
}

// A crash after publishing but before the commit leaves the row pending. The
// retry must not put a second copy of the event in the stream.
func TestRelay_RepublishAfterLostCommitIsDeduplicated(t *testing.T) {
	store := newMemOutbox()
	id := store.add(SubjectPostCreated, `{"post":{"id":1}}`)
	store.failCommits = 1
	relay := newTestRelay(t, store)

	if err := relay.drainOnce(context.Background()); err == nil {
		t.Fatal("drainOnce reported success although the commit failed")
	}
	if got := store.row(id).status; got != "pending" {
		t.Fatalf("row status after lost commit = %q, want pending", got)
	}

	if err := relay.drainOnce(context.Background()); err != nil {
		t.Fatalf("retry drainOnce: %v", err)
	}
	if got := store.row(id).status; got != "published" {
		t.Errorf("row status after retry = %q, want published", got)
	}
	if got := streamMsgs(t, relay, StreamEvents); got != 1 {
		t.Errorf("stream holds %d messages, want 1", got)
	}
}

// Stopping in the middle of a batch must keep what the batch has already
// published, and must not count the interrupted row as a failed attempt.
func TestRelay_StoppedMidBatchKeepsWhatItPublished(t *testing.T) {
	store := newMemOutbox()
	first := store.add(SubjectPostCreated, `{"post":{"id":1}}`)
	second := store.add(SubjectPostCreated, `{"post":{"id":2}}`)
	relay := newTestRelay(t, store)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.afterMarkPublished = cancel // the relay is told to stop after the first row

	if err := relay.drainOnce(ctx); err != nil {
		t.Fatalf("drainOnce: %v", err)
	}

	if got := store.row(first).status; got != "published" {
		t.Errorf("first row status = %q, want published: it was on the stream before the stop", got)
	}
	if got := store.row(second); got.status != "pending" || got.Attempts != 0 || got.lastError != "" {
		t.Errorf("second row = %+v, want untouched and pending", got)
	}
	if got := streamMsgs(t, relay, StreamEvents); got != 1 {
		t.Errorf("stream holds %d messages, want 1", got)
	}
}

func TestRelay_RunStopsOnCancellation(t *testing.T) {
	store := newMemOutbox()
	id := store.add(SubjectPostCreated, `{"post":{"id":1}}`)
	relay := newTestRelay(t, store, WithPollInterval(5*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()
	waitFor(t, "the row to be published by the loop", func() bool { return store.row(id).status == "published" })

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil on cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}
