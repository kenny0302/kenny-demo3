package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

func TestDispatch_DecodesTypedEventAndAcks(t *testing.T) {
	r := NewRouter(zap.NewNop())
	var got PostCreated
	Handle(r, func(_ context.Context, e PostCreated) error {
		got = e
		return nil
	})

	created := time.Date(2026, 5, 26, 12, 0, 0, 0, time.UTC)
	reply := int64(7)
	data, err := json.Marshal(&PostCreated{
		Envelope: Envelope{SchemaVersion: "1.0", EventID: "01EVT", OccurredAt: created},
		Post: Post{
			ID: 42, ActivityID: "https://plaza.example/posts/abc", ActorKind: "local", ActorID: 9,
			Content: "hello", Visibility: "public", ReplyToID: &reply, CreatedAt: created,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if d := r.Dispatch(context.Background(), SubjectPostCreated, data); d != Ack {
		t.Fatalf("disposition = %v, want ack", d)
	}
	if got.EventID != "01EVT" || got.Post.ID != 42 || got.Post.ActorID != 9 || got.Post.Visibility != "public" {
		t.Errorf("handler got %+v", got)
	}
	if got.Post.ReplyToID == nil || *got.Post.ReplyToID != 7 || !got.Post.CreatedAt.Equal(created) {
		t.Errorf("handler got reply_to/created_at %v/%v", got.Post.ReplyToID, got.Post.CreatedAt)
	}
}

func TestDispatch_HandlerErrorAsksForRetry(t *testing.T) {
	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, Followed) error { return errors.New("redis down") })

	if d := r.Dispatch(context.Background(), SubjectFollowed, []byte(`{"follower_id":1}`)); d != Retry {
		t.Fatalf("disposition = %v, want retry", d)
	}
}

func TestDispatch_UndecodablePayloadIsDroppedWithoutCallingHandler(t *testing.T) {
	r := NewRouter(zap.NewNop())
	called := false
	Handle(r, func(context.Context, PostCreated) error {
		called = true
		return nil
	})

	if d := r.Dispatch(context.Background(), SubjectPostCreated, []byte(`{"post": "not an object"}`)); d != Drop {
		t.Fatalf("disposition = %v, want drop: redelivering a poison message cannot succeed", d)
	}
	if called {
		t.Error("handler ran for an undecodable payload")
	}
}

func TestDispatch_SubjectWithoutHandlerIsAcked(t *testing.T) {
	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, PostCreated) error { return nil })

	if d := r.Dispatch(context.Background(), SubjectUnfollowed, []byte(`{}`)); d != Ack {
		t.Fatalf("disposition = %v, want ack", d)
	}
}

func TestRouter_SubjectsAreTheHandledEventsOnly(t *testing.T) {
	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, Followed) error { return nil })
	Handle(r, func(context.Context, PostCreated) error { return nil })

	got := r.Subjects()
	if len(got) != 2 || got[0] != SubjectPostCreated || got[1] != SubjectFollowed {
		t.Fatalf("subjects = %v, want [%s %s]", got, SubjectPostCreated, SubjectFollowed)
	}
}

// The wire format is a contract with every consumer: envelope fields sit at
// the top level next to the payload, as SDD §8.3 shows.
func TestWireFormat_EnvelopeIsFlattenedIntoTheEvent(t *testing.T) {
	data, err := json.Marshal(&Followed{
		Envelope:     Envelope{SchemaVersion: "1.0", EventID: "01EVT", OccurredAt: time.Unix(0, 0).UTC()},
		FollowerKind: "local", FollowerID: 1, FolloweeKind: "local", FolloweeID: 2,
		State: "accepted", ActivityID: "https://plaza.example/follows/x",
	})
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]any
	if err := json.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		"schema_version", "event_id", "occurred_at",
		"follower_kind", "follower_id", "followee_kind", "followee_id", "state", "activity_id",
	} {
		if _, ok := wire[key]; !ok {
			t.Errorf("wire payload is missing top-level %q: %s", key, data)
		}
	}
	if len(wire) != 9 {
		t.Errorf("wire payload has %d keys, want 9: %s", len(wire), data)
	}
}

// recordingTx is a pgx.Tx that captures Exec calls. Emit uses nothing else.
type recordingTx struct {
	pgx.Tx
	sql  string
	args []any
	err  error
}

func (tx *recordingTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.sql, tx.args = sql, args
	return pgconn.CommandTag{}, tx.err
}

func TestEmit_WritesStampedEventToOutboxUnderItsSubject(t *testing.T) {
	tx := &recordingTx{}
	evt := &Unfollowed{FollowerID: 1, FolloweeKind: "local", FolloweeID: 2}

	before := time.Now().Add(-time.Second)
	if err := Emit(context.Background(), tx, evt); err != nil {
		t.Fatalf("Emit: %v", err)
	}

	if len(tx.args) != 2 || tx.args[0] != SubjectUnfollowed {
		t.Fatalf("outbox row args = %v, want subject %q first", tx.args, SubjectUnfollowed)
	}
	var stored Unfollowed
	if err := json.Unmarshal(tx.args[1].([]byte), &stored); err != nil {
		t.Fatalf("outbox payload is not the event JSON: %v", err)
	}
	if stored.SchemaVersion != "1.0" || len(stored.EventID) != 26 || stored.OccurredAt.Before(before) {
		t.Errorf("envelope not stamped: %+v", stored.Envelope)
	}
	if stored.FollowerID != 1 || stored.FolloweeID != 2 || stored.FolloweeKind != "local" {
		t.Errorf("payload = %+v", stored)
	}
}

func TestEmit_KeepsEnvelopeFieldsTheProducerSet(t *testing.T) {
	tx := &recordingTx{}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	evt := &PostCreated{Envelope: Envelope{OccurredAt: at}}

	if err := Emit(context.Background(), tx, evt); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	if !evt.OccurredAt.Equal(at) {
		t.Errorf("occurred_at = %v, want the producer's %v", evt.OccurredAt, at)
	}
	if evt.EventID == "" {
		t.Error("event id not stamped")
	}
}

func TestEmit_ReturnsOutboxWriteFailure(t *testing.T) {
	tx := &recordingTx{err: errors.New("tx aborted")}
	if err := Emit(context.Background(), tx, &Followed{}); err == nil {
		t.Fatal("Emit swallowed the outbox insert error")
	}
}

func TestPublishRetryDelay_BacksOffExponentiallyToFiveMinutes(t *testing.T) {
	for attempts, want := range map[int32]time.Duration{
		1: 2 * time.Second, 2: 4 * time.Second, 3: 8 * time.Second, 8: 256 * time.Second, 9: 300 * time.Second, 20: 300 * time.Second,
	} {
		if got := publishRetryDelay(attempts); got != want {
			t.Errorf("publishRetryDelay(%d) = %v, want %v", attempts, got, want)
		}
	}
}

func TestRetryDelay_GrowsWithEachFailedDelivery(t *testing.T) {
	for delivered, want := range map[uint64]time.Duration{
		0: time.Second, 1: time.Second, 2: 5 * time.Second, 3: 30 * time.Second, 4: 2 * time.Minute, 5: 2 * time.Minute, 99: 2 * time.Minute,
	} {
		if got := retryDelay(delivered); got != want {
			t.Errorf("retryDelay(%d) = %v, want %v", delivered, got, want)
		}
	}
}

// Markup must not be inflated on the wire: an inbox activity is mostly HTML
// and has to stay under the broker's message size limit.
func TestWireFormat_LeavesMarkupUnescapedAndRoundTrips(t *testing.T) {
	tx := &recordingTx{}
	body := `{"type":"Create","object":{"content":"<p>a &amp; b</p>"}}`
	evt := &InboxReceived{ActivityID: "https://remote.example/a/1", ActivityType: "Create", Body: json.RawMessage(body)}

	if err := Emit(context.Background(), tx, evt); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	wire := tx.args[1].([]byte)

	if !bytes.Contains(wire, []byte(`<p>a &amp; b</p>`)) {
		t.Errorf("markup was escaped on the wire: %s", wire)
	}
	if bytes.HasSuffix(wire, []byte("\n")) {
		t.Error("payload ends with a newline")
	}
	var back InboxReceived
	if err := json.Unmarshal(wire, &back); err != nil {
		t.Fatalf("payload does not decode: %v", err)
	}
	if string(back.Body) != body || back.ActivityID != evt.ActivityID {
		t.Errorf("round trip changed the event: %+v", back)
	}
}
