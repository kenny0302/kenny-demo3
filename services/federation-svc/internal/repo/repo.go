// Package repo is federation-svc's slice of the shared PG. It owns
// remote_actors, federation_deliveries, and inbox_processed; it READS from
// accounts and posts.
//
// Cross-service DB reads are allowed in Plaza for "identity-shaped" tables
// (accounts) and append-only event tables (posts). Writes outside this svc's
// own tables are not allowed (see ADR-007). Inserts to posts/follows for
// remote activities go through post-svc/social-svc gRPC.
//
// The package holds two adapters with the same methods: Repo (Postgres) and
// Memory (in-memory, for tests). The modules that use them (delivery,
// inbound, handler) each declare the narrow store interface they need.
package repo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repo struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

// LocalActor is the slice of accounts that federation needs to serve the
// Actor document and sign outbound activities.
type LocalActor struct {
	ID            int64
	Username      string
	DisplayName   string
	AvatarURL     string
	Bio           string
	PrivateKeyPEM string
	PublicKeyPEM  string
}

var ErrNotFound = errors.New("not found")

// ErrRemoteActorConflict is returned by UpsertRemoteActor when another
// remote actor (a different actor URI) already holds the same
// username@domain. That happens when a remote account is deleted and
// re-created under a new URI. The existing row is left untouched: nothing
// here can tell which of the two the name now belongs to.
var ErrRemoteActorConflict = errors.New("another remote actor holds this username@domain")

// uniqueViolation is the SQLSTATE for a violated unique constraint.
const uniqueViolation = "23505"

func (r *Repo) FindLocalActorByUsername(ctx context.Context, username string) (LocalActor, error) {
	var a LocalActor
	err := r.pool.QueryRow(ctx, `
		SELECT id, username, display_name, COALESCE(avatar_url,''), COALESCE(bio,''),
		       private_key_pem, public_key_pem
		  FROM accounts
		 WHERE username = $1`, username,
	).Scan(&a.ID, &a.Username, &a.DisplayName, &a.AvatarURL, &a.Bio, &a.PrivateKeyPEM, &a.PublicKeyPEM)
	if errors.Is(err, pgx.ErrNoRows) {
		return LocalActor{}, ErrNotFound
	}
	return a, err
}

type RemoteActor struct {
	ID           int64
	ActorURI     string
	Username     string
	Domain       string
	InboxURL     string
	SharedInbox  string
	PublicKeyPEM string
	PublicKeyID  string
	DisplayName  string
	AvatarURL    string
	// FetchedAt is when the actor document was last fetched from its
	// server. Set by the store on upsert; callers use it to age the cache.
	FetchedAt time.Time
}

// UpsertRemoteActor caches a fetched remote actor, keyed by actor URI. For a
// URI already cached it refreshes the inboxes, the key, the display name and
// avatar, and fetched_at; username and domain are those of the first fetch.
// It returns ErrRemoteActorConflict when username@domain belongs to another
// actor URI.
func (r *Repo) UpsertRemoteActor(ctx context.Context, a RemoteActor) (RemoteActor, error) {
	err := r.pool.QueryRow(ctx, `
		INSERT INTO remote_actors (actor_uri, username, domain, inbox_url, shared_inbox,
		                          public_key_pem, public_key_id, display_name, avatar_url)
		VALUES ($1, $2, $3, $4, NULLIF($5,''), $6, $7, NULLIF($8,''), NULLIF($9,''))
		ON CONFLICT (actor_uri) DO UPDATE
		    SET inbox_url = EXCLUDED.inbox_url,
		        shared_inbox = EXCLUDED.shared_inbox,
		        public_key_pem = EXCLUDED.public_key_pem,
		        public_key_id = EXCLUDED.public_key_id,
		        display_name = EXCLUDED.display_name,
		        avatar_url = EXCLUDED.avatar_url,
		        fetched_at = now()
		RETURNING id, fetched_at`,
		a.ActorURI, a.Username, a.Domain, a.InboxURL, a.SharedInbox,
		a.PublicKeyPEM, a.PublicKeyID, a.DisplayName, a.AvatarURL,
	).Scan(&a.ID, &a.FetchedAt)
	// ON CONFLICT covers actor_uri, so the only unique constraint left to
	// violate is UNIQUE (username, domain).
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == uniqueViolation {
		return RemoteActor{}, fmt.Errorf("%w: %s@%s", ErrRemoteActorConflict, a.Username, a.Domain)
	}
	return a, err
}

func (r *Repo) FindRemoteActorByURI(ctx context.Context, uri string) (RemoteActor, error) {
	var a RemoteActor
	var shared, displayName, avatar *string
	err := r.pool.QueryRow(ctx, `
		SELECT id, actor_uri, username, domain, inbox_url, shared_inbox,
		       public_key_pem, public_key_id, display_name, avatar_url, fetched_at
		  FROM remote_actors
		 WHERE actor_uri = $1`, uri,
	).Scan(&a.ID, &a.ActorURI, &a.Username, &a.Domain, &a.InboxURL, &shared,
		&a.PublicKeyPEM, &a.PublicKeyID, &displayName, &avatar, &a.FetchedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return RemoteActor{}, ErrNotFound
	}
	if shared != nil {
		a.SharedInbox = *shared
	}
	if displayName != nil {
		a.DisplayName = *displayName
	}
	if avatar != nil {
		a.AvatarURL = *avatar
	}
	return a, err
}

// InboxProcessed reports whether the inbound activity was already recorded
// by MarkInboxProcessed.
func (r *Repo) InboxProcessed(ctx context.Context, activityID string) (bool, error) {
	var seen bool
	err := r.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM inbox_processed WHERE activity_id = $1)`, activityID,
	).Scan(&seen)
	return seen, err
}

// MarkInboxProcessed records an inbound activity as processed. Returns true
// if it was already recorded.
func (r *Repo) MarkInboxProcessed(ctx context.Context, activityID, activityType string) (already bool, err error) {
	tag, err := r.pool.Exec(ctx, `
		INSERT INTO inbox_processed (activity_id, activity_type)
		VALUES ($1, $2)
		ON CONFLICT (activity_id) DO NOTHING`, activityID, activityType,
	)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 0, nil
}

// DeliveryStatus is federation_deliveries.status.
type DeliveryStatus string

const (
	// DeliveryPending: waiting for its first attempt, leased to an attempt
	// in flight, or waiting for a retry. Claimable once next_retry_at passes.
	DeliveryPending DeliveryStatus = "pending"
	// DeliverySuccess: the target inbox answered 2xx.
	DeliverySuccess DeliveryStatus = "success"
	// DeliveryFailed: every retry was used up.
	DeliveryFailed DeliveryStatus = "failed"
	// DeliveryDropped: gave up at once on an error retrying cannot fix.
	DeliveryDropped DeliveryStatus = "dropped"
)

// Delivery is one queued POST of an activity to one remote inbox.
type Delivery struct {
	ID           int64
	ActivityID   string
	ActivityType string
	ActorURI     string
	TargetInbox  string
	Body         []byte
	// Attempts counts claims, including the one that returned this value:
	// it is 1 during the first attempt.
	Attempts int32
}

// Settlement is the result of one delivery attempt, as written back to the
// queue. Status DeliveryPending means "retry once RetryAfter has passed";
// RetryAfter is ignored for the other statuses.
type Settlement struct {
	Status     DeliveryStatus
	HTTPStatus int    // 0 when no response was received
	Error      string // empty on success
	RetryAfter time.Duration
}

// EnqueueDelivery queues d. Queuing the same activity for the same inbox
// again is a no-op, so the caller can safely re-run after a partial failure.
func (r *Repo) EnqueueDelivery(ctx context.Context, d Delivery) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO federation_deliveries
		    (activity_id, activity_type, actor_uri, target_inbox, body)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (activity_id, target_inbox) DO NOTHING`,
		d.ActivityID, d.ActivityType, d.ActorURI, d.TargetInbox, d.Body,
	)
	return err
}

// ClaimDeliveries hands out up to limit due deliveries and leases each one:
// a claimed delivery is invisible to every other claim until it is settled
// or the lease runs out. The lease is what lets several workers (and several
// replicas) poll the same queue without delivering the same row twice, and
// what returns a delivery to the queue if its worker dies mid-attempt.
func (r *Repo) ClaimDeliveries(ctx context.Context, limit int, lease time.Duration) ([]Delivery, error) {
	rows, err := r.pool.Query(ctx, `
		UPDATE federation_deliveries
		   SET attempts = attempts + 1,
		       last_attempt_at = now(),
		       next_retry_at = now() + make_interval(secs => $2::double precision)
		 WHERE id IN (
		     SELECT id FROM federation_deliveries
		      WHERE status='pending' AND next_retry_at <= now()
		      ORDER BY next_retry_at, id
		      LIMIT $1
		      FOR UPDATE SKIP LOCKED
		 )
		RETURNING id, activity_id, activity_type, actor_uri, target_inbox, body, attempts`,
		limit, lease.Seconds(),
	)
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	defer rows.Close()
	var out []Delivery
	for rows.Next() {
		var d Delivery
		if err := rows.Scan(&d.ID, &d.ActivityID, &d.ActivityType,
			&d.ActorURI, &d.TargetInbox, &d.Body, &d.Attempts); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// SettleDelivery writes the result of an attempt. Only a pending delivery
// can be settled: a terminal status is never overwritten, so a late result
// from an attempt that outlived its lease cannot reopen a finished delivery.
func (r *Repo) SettleDelivery(ctx context.Context, id int64, s Settlement) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE federation_deliveries
		   SET status = $2,
		       http_status = $3,
		       error = NULLIF($4, ''),
		       next_retry_at = now() + make_interval(secs => $5::double precision)
		 WHERE id = $1 AND status = 'pending'`,
		id, string(s.Status), s.HTTPStatus, s.Error, s.RetryAfter.Seconds(),
	)
	return err
}

// LocalPost is a local post joined to its author's username, as needed to
// build the outbound Create activity.
type LocalPost struct {
	ID         int64
	ActivityID string
	ActorID    int64
	Username   string
	Content    string
	CreatedAt  time.Time
	ReplyToID  *int64
}

func (r *Repo) FindLocalPostByID(ctx context.Context, id int64) (LocalPost, error) {
	var p LocalPost
	err := r.pool.QueryRow(ctx, `
		SELECT p.id, p.activity_id, p.actor_id, a.username, p.content, p.created_at, p.reply_to_id
		  FROM posts p
		  JOIN accounts a ON a.id = p.actor_id
		 WHERE p.id = $1 AND p.origin='local' AND p.deleted_at IS NULL`, id,
	).Scan(&p.ID, &p.ActivityID, &p.ActorID, &p.Username, &p.Content, &p.CreatedAt, &p.ReplyToID)
	if errors.Is(err, pgx.ErrNoRows) {
		return LocalPost{}, ErrNotFound
	}
	return p, err
}

// DeliveryTarget is a remote follower's inboxes: where an outbound activity
// of the followed local actor has to be delivered.
type DeliveryTarget struct {
	ActorURI    string
	Inbox       string
	SharedInbox string
}

// RemoteFollowersOf returns the remote_actors who follow the given local
// account. Used to build the recipient list for outbound Create activities.
//
// NOTE: this reads the follows table, which belongs to social-svc and is not
// among the shared reads ADR-007 lists (accounts, posts). Left as is; it
// needs either an ADR amendment or a social-svc query.
func (r *Repo) RemoteFollowersOf(ctx context.Context, localActorID int64) ([]DeliveryTarget, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT ra.actor_uri, ra.inbox_url, COALESCE(ra.shared_inbox,'')
		  FROM follows f
		  JOIN remote_actors ra ON ra.id = f.follower_id
		 WHERE f.followee_kind = 'local'
		   AND f.followee_id = $1
		   AND f.follower_kind = 'remote'
		   AND f.state = 'accepted'`, localActorID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DeliveryTarget
	for rows.Next() {
		var t DeliveryTarget
		if err := rows.Scan(&t.ActorURI, &t.Inbox, &t.SharedInbox); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
