// Package events is the single home of Plaza's domain events: what they are
// called, what they carry, and how they travel.
//
//   - The catalog (this file) names every subject and its typed payload.
//     Producers and consumers share these types, so the wire format has one
//     definition.
//   - Emit writes an event to the transactional outbox inside the caller's SQL
//     transaction; Relay publishes outbox rows to NATS JetStream.
//   - Publish sends an event straight to JetStream, for producers that have no
//     domain write to commit alongside it.
//   - EnsureStreams declares the JetStream streams, once, for every service.
//   - Router decodes delivered messages into typed events and runs handlers
//     under one ack policy.
//
// Delivery is at-least-once (ADR-001): handlers must tolerate a repeat.
package events

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/oklog/ulid/v2"
)

// Subjects, following <domain>.<event>.<version> (SDD §8.1).
const (
	SubjectPostCreated   = "post.created.v1"
	SubjectFollowed      = "social.followed.v1"
	SubjectUnfollowed    = "social.unfollowed.v1"
	SubjectInboxReceived = "federation.inbox.received.v1"
)

const schemaVersion = "1.0"

// Event is a catalogued domain event. The types in this file are the only
// implementations.
type Event interface {
	// Subject is the NATS subject the event is published on.
	Subject() string
	envelope() *Envelope
}

// Envelope is the metadata every event carries. Emit and Publish fill in any
// field the producer left empty; producers normally leave all of it empty.
type Envelope struct {
	SchemaVersion string `json:"schema_version"`
	// EventID is unique per event: a ULID, unless the producer sets its own.
	// A producer does that to make the id a function of what happened, so
	// that publishing the same fact twice is deduplicated by JetStream.
	EventID    string    `json:"event_id"`
	OccurredAt time.Time `json:"occurred_at"`
}

func (e *Envelope) envelope() *Envelope { return e }

// stamp fills in the envelope fields the producer did not set.
func stamp(evt Event, now time.Time) {
	env := evt.envelope()
	if env.SchemaVersion == "" {
		env.SchemaVersion = schemaVersion
	}
	if env.EventID == "" {
		env.EventID = ulid.Make().String()
	}
	if env.OccurredAt.IsZero() {
		env.OccurredAt = now.UTC()
	}
}

// marshal encodes evt as it goes on the wire. HTML characters are left as they
// are: post content and inbox activities are full of markup, and escaping
// every '<', '>' and '&' to six bytes can quadruple a payload towards the
// broker's message size limit for no benefit to any consumer.
func marshal(evt Event) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(evt); err != nil {
		return nil, fmt.Errorf("marshal %s: %w", evt.Subject(), err)
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// PostCreated is emitted by post-svc when a post is committed.
type PostCreated struct {
	Envelope
	Post Post `json:"post"`
}

func (*PostCreated) Subject() string { return SubjectPostCreated }

// Post is the post snapshot carried by PostCreated.
type Post struct {
	ID         int64     `json:"id"`
	ActivityID string    `json:"activity_id"`
	ActorKind  string    `json:"actor_kind"` // local | remote
	ActorID    int64     `json:"actor_id"`
	Content    string    `json:"content"`
	Visibility string    `json:"visibility"` // public | unlisted | followers
	ReplyToID  *int64    `json:"reply_to_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// Followed is emitted by social-svc when a follow is created or re-requested.
type Followed struct {
	Envelope
	FollowerKind string `json:"follower_kind"`
	FollowerID   int64  `json:"follower_id"`
	FolloweeKind string `json:"followee_kind"`
	FolloweeID   int64  `json:"followee_id"`
	State        string `json:"state"` // pending | accepted
	ActivityID   string `json:"activity_id"`
}

func (*Followed) Subject() string { return SubjectFollowed }

// Unfollowed is emitted by social-svc when a follow is removed.
type Unfollowed struct {
	Envelope
	FollowerID   int64  `json:"follower_id"`
	FolloweeKind string `json:"followee_kind"`
	FolloweeID   int64  `json:"followee_id"`
}

func (*Unfollowed) Subject() string { return SubjectUnfollowed }

// InboxReceived is published by federation-svc for every signature-verified
// activity accepted at the inbox.
type InboxReceived struct {
	Envelope
	ActivityID   string          `json:"activity_id"`
	ActivityType string          `json:"activity_type"`
	Actor        string          `json:"actor"`
	Body         json.RawMessage `json:"body"` // the activity as received
}

func (*InboxReceived) Subject() string { return SubjectInboxReceived }
