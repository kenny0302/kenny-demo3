package delivery

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// Subscription is federation-svc's durable consumer for outbound federation.
var Subscription = events.Subscription{
	Durable:     "federation-svc-outbound",
	Description: "Builds outbound Activities for federation",
}

// Enqueuer turns domain events into queued deliveries, one per recipient
// inbox.
type Enqueuer struct {
	store  Store
	ids    identity.Local
	egress egress.Policy
	log    *zap.Logger
}

// NewEnqueuer returns an Enqueuer that queues deliveries only to inboxes
// policy allows connecting to.
func NewEnqueuer(store Store, ids identity.Local, policy egress.Policy, log *zap.Logger) *Enqueuer {
	return &Enqueuer{store: store, ids: ids, egress: policy, log: log}
}

// Register adds the outbound federation handlers to r.
func (e *Enqueuer) Register(r *events.Router) {
	events.Handle(r, e.OnPostCreated)
}

// OnPostCreated queues a Create{Note} delivery for every remote inbox that
// follows the author.
//
// A returned error asks for the event to be redelivered, and every failure
// to read or to queue returns one: acking after a failed enqueue would lose
// that delivery for good. Redelivery runs the whole handler again, which is
// safe because the activity is rebuilt identically and enqueuing is
// idempotent per (activity, inbox).
//
// One inbox that cannot be queued does not hold back the others: every
// target is tried, and the error returned afterwards names the ones that
// failed, so the redelivery only has those left to do. An inbox URL that the
// egress policy refuses is skipped for good, since no retry can make it
// acceptable.
func (e *Enqueuer) OnPostCreated(ctx context.Context, evt events.PostCreated) error {
	if evt.Post.ActorKind != "local" {
		// Only posts this instance originates are announced to other servers.
		return nil
	}
	post, err := e.store.FindLocalPostByID(ctx, evt.Post.ID)
	if errors.Is(err, repo.ErrNotFound) {
		// Deleted before we got here. Redelivery cannot bring it back.
		e.log.Info("post gone before federation", zap.Int64("post", evt.Post.ID))
		return nil
	}
	if err != nil {
		return fmt.Errorf("find local post %d: %w", evt.Post.ID, err)
	}
	to, cc, ok := audience(evt.Post.Visibility, e.ids.Followers(post.Username))
	if !ok {
		return nil
	}
	activityID, body, err := createNote(e.ids, post, to, cc)
	if err != nil {
		return fmt.Errorf("build create: %w", err)
	}

	targets, err := e.store.RemoteFollowersOf(ctx, post.ActorID)
	if err != nil {
		return fmt.Errorf("remote followers: %w", err)
	}
	// One POST per server, not per follower: followers behind the same
	// shared inbox are reached by a single delivery.
	seen := make(map[string]struct{}, len(targets))
	var queued int
	var failed []error
	for _, t := range targets {
		inbox := t.Inbox
		if t.SharedInbox != "" {
			inbox = t.SharedInbox
		}
		if _, dup := seen[inbox]; dup {
			continue
		}
		seen[inbox] = struct{}{}
		// Actors cached before inbox URLs were vetted on fetch may carry
		// anything here.
		if err := e.egress.CheckURL(inbox); err != nil {
			e.log.Warn("skipping follower with an unusable inbox",
				zap.String("follower", t.ActorURI), zap.Error(err))
			continue
		}
		err := e.store.EnqueueDelivery(ctx, repo.Delivery{
			ActivityID:   activityID,
			ActivityType: "Create",
			ActorURI:     e.ids.ActorURI(post.Username),
			TargetInbox:  inbox,
			Body:         body,
		})
		if err != nil {
			failed = append(failed, fmt.Errorf("enqueue delivery to %s: %w", inbox, err))
			continue
		}
		queued++
	}
	e.log.Info("queued federation delivery",
		zap.Int64("post", post.ID),
		zap.Int("targets", queued),
		zap.Int("failed", len(failed)),
	)
	return errors.Join(failed...)
}
