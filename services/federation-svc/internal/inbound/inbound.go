// Package inbound turns an HTTP request to the inbox into a verified inbound
// activity, or a typed rejection. Everything that makes an activity
// trustworthy sits behind Receive:
//
//   - the body is bounded;
//   - the HTTP Signature and Digest are valid, and the request was signed
//     for this server and not another (pkg/httpsig);
//   - the signing key is resolved from the remote actor cache, or from the
//     actor's server on a miss, when the cached copy is older than keyTTL,
//     and when the cached key fails to verify (the remote rotated its key);
//   - a request that does not verify costs at most one fetch per actor per
//     lookupInterval and never a write: an actor is stored only after a
//     request signed with its key has verified;
//   - the signer is the activity's actor, and the activity id is the
//     signer's to mint;
//   - an activity already processed is acknowledged without being published
//     again;
//   - a new one is published as events.InboxReceived and only then recorded
//     as processed, so a failed publish is retried by the sender instead of
//     being lost.
//
// Callers get an activity they can act on without re-checking any of it.
package inbound

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/pkg/httpsig"
	"github.com/kenny0302/plaza/services/federation-svc/internal/remotefetch"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

const (
	// MaxBodyBytes is the largest activity the inbox accepts. The body
	// travels on inside an events.InboxReceived, which has to fit a NATS
	// message (1 MB by default) with room for the envelope and for JSON
	// escaping; a body the bus cannot carry would be answered with a 503
	// the sender retries forever, instead of a 413 it gives up on.
	MaxBodyBytes = 512 << 10

	// keyTTL is how long a cached remote actor (and its key) is trusted
	// without asking its server again.
	keyTTL = 24 * time.Hour

	recordTimeout = 5 * time.Second
)

// Store is the persistence seam of the inbound module: the remote actor
// cache and the record of processed activities. Adapters: repo.Repo
// (Postgres) and repo.Memory.
type Store interface {
	// FindRemoteActorByURI returns repo.ErrNotFound when the actor is not cached.
	FindRemoteActorByURI(ctx context.Context, uri string) (repo.RemoteActor, error)
	UpsertRemoteActor(ctx context.Context, a repo.RemoteActor) (repo.RemoteActor, error)
	InboxProcessed(ctx context.Context, activityID string) (bool, error)
	MarkInboxProcessed(ctx context.Context, activityID, activityType string) (already bool, err error)
}

var (
	_ Store = (*repo.Repo)(nil)
	_ Store = (*repo.Memory)(nil)
)

// Publisher hands a verified activity on for processing. Returning nil means
// the event is durably stored.
type Publisher func(ctx context.Context, evt events.Event) error

// Reason says why a request was rejected.
type Reason int

const (
	// Malformed: the body is not an activity with an id, a type and an actor.
	Malformed Reason = iota + 1
	// TooLarge: the body exceeds MaxBodyBytes.
	TooLarge
	// Unauthenticated: no valid signature, or the signing key could not be
	// established. Covers a remote actor server that is unreachable, so the
	// sender may retry.
	Unauthenticated
	// Forbidden: validly signed, but the signer may not send this activity:
	// it names another actor, or an id the signer's server does not own; or
	// the signer cannot be recorded because its username@domain is held by
	// a different actor URI. Retrying cannot help.
	Forbidden
)

func (r Reason) String() string {
	switch r {
	case Malformed:
		return "malformed"
	case TooLarge:
		return "too large"
	case Unauthenticated:
		return "unauthenticated"
	case Forbidden:
		return "forbidden"
	default:
		return fmt.Sprintf("reason(%d)", int(r))
	}
}

// Rejection is the error Receive returns when the request itself is at
// fault. Any other error from Receive is a failure on our side.
type Rejection struct {
	Reason Reason
	Err    error
}

func (r *Rejection) Error() string { return r.Reason.String() + ": " + r.Err.Error() }
func (r *Rejection) Unwrap() error { return r.Err }

func reject(reason Reason, err error) error { return &Rejection{Reason: reason, Err: err} }

// Received is a verified inbound activity.
type Received struct {
	Activity apub.Activity
	// Signer is the remote actor whose key signed the request. It is always
	// the activity's actor.
	Signer repo.RemoteActor
	// Replayed reports that the activity had been processed before; it was
	// acknowledged but not published again.
	Replayed bool
}

// Config is what an Inbox is built from.
type Config struct {
	Store     Store
	Directory *remotefetch.Fetcher
	Publish   Publisher
	// Hosts are the Host header values this instance is addressed by
	// (identity.Local.Hosts). A request signed for any other host is
	// rejected: it was signed for another server and replayed here.
	Hosts []string
	Log   *zap.Logger
	// Now is the clock. Nil means time.Now.
	Now func() time.Time
}

// Inbox is the inbound module. Build one with New.
type Inbox struct {
	store     Store
	directory *remotefetch.Fetcher
	publish   Publisher
	hosts     []string
	log       *zap.Logger
	now       func() time.Time
	lookups   *lookupMemo
}

func New(cfg Config) *Inbox {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Inbox{
		store:     cfg.Store,
		directory: cfg.Directory,
		publish:   cfg.Publish,
		hosts:     cfg.Hosts,
		log:       cfg.Log,
		now:       now,
		lookups:   newLookupMemo(),
	}
}

// Receive verifies the request and, for an activity not seen before,
// publishes it. The error is a *Rejection when the request is at fault;
// otherwise the activity was not accepted because of a failure on our side
// and the sender should retry.
func (in *Inbox) Receive(r *http.Request) (Received, error) {
	ctx := r.Context()

	body, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil {
		return Received{}, reject(Malformed, fmt.Errorf("read body: %w", err))
	}
	if len(body) > MaxBodyBytes {
		return Received{}, reject(TooLarge, fmt.Errorf("body larger than %d bytes", MaxBodyBytes))
	}

	signer, err := in.authenticate(r, body)
	if err != nil {
		return Received{}, err
	}

	var act apub.Activity
	if err := json.Unmarshal(body, &act); err != nil {
		return Received{}, reject(Malformed, fmt.Errorf("decode activity: %w", err))
	}
	if act.ID == "" || act.Type == "" || act.Actor == "" {
		return Received{}, reject(Malformed, errors.New("activity needs id, type and actor"))
	}
	// The signature proves who sent the request, not who the activity says
	// acted. Without this check any remote actor could speak for any other.
	if act.Actor != signer.ActorURI {
		return Received{}, reject(Forbidden,
			fmt.Errorf("signed by %q but names actor %q", signer.ActorURI, act.Actor))
	}
	// Processed activities are remembered by id alone, so an id has to come
	// from the server that mints it. Otherwise an actor could burn another
	// server's ids and have that server's real activities dropped as replays.
	if idURL, err := url.Parse(act.ID); err != nil || !strings.EqualFold(idURL.Host, signer.Domain) {
		return Received{}, reject(Forbidden,
			fmt.Errorf("activity id %q is not on the signer's host %q", act.ID, signer.Domain))
	}
	received := Received{Activity: act, Signer: signer}

	seen, err := in.store.InboxProcessed(ctx, act.ID)
	if err != nil {
		return Received{}, fmt.Errorf("inbound: check processed: %w", err)
	}
	if seen {
		received.Replayed = true
		return received, nil
	}

	// Publish first, record second. Recording first would make a failed
	// publish permanent: the sender's retry would look like a replay.
	evt := &events.InboxReceived{
		Envelope:     events.Envelope{EventID: eventID(act.ID)},
		ActivityID:   act.ID,
		ActivityType: act.Type,
		Actor:        act.Actor,
		Body:         json.RawMessage(body),
	}
	if err := in.publish(ctx, evt); err != nil {
		return Received{}, fmt.Errorf("inbound: publish: %w", err)
	}

	// The activity is accepted from here on, whatever happens to the record:
	// if recording fails, a later replay is published a second time, which
	// consumers must tolerate anyway (delivery is at-least-once, ADR-001).
	// Detached from the request so a sender hanging up cannot cause that.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	if _, err := in.store.MarkInboxProcessed(rctx, act.ID, act.Type); err != nil {
		in.log.Error("inbound: activity published but not recorded as processed",
			zap.String("activity_id", act.ID), zap.Error(err))
	}
	return received, nil
}

// eventID derives the event id from the activity id, so publishing the same
// activity twice (two concurrent copies, or a retry after a crash between
// publish and record) carries the same JetStream message id and is dropped
// by the broker inside its duplicate window. The digest, not the raw id,
// because the id is a remote-chosen string of any length and content and the
// message id travels in a NATS header.
func eventID(activityID string) string {
	sum := sha256.Sum256([]byte(activityID))
	return hex.EncodeToString(sum[:])
}

// authenticate verifies the request's signature and returns the remote actor
// that owns the key it verified against, stored in the actor cache.
func (in *Inbox) authenticate(r *http.Request, body []byte) (repo.RemoteActor, error) {
	ctx := r.Context()
	opts := httpsig.VerifyOptions{RequireDigest: true, Hosts: in.hosts, Now: in.now}

	var (
		signer     repo.RemoteActor
		stored     bool  // signer is the cached copy, not the directory's answer
		resolveErr error // the key could not be resolved (our fault or the remote's)
	)
	err := httpsig.Verify(r, body, func(keyID string) (string, error) {
		signer, stored, resolveErr = in.keyOwner(ctx, keyID)
		return signer.PublicKeyPEM, resolveErr
	}, opts)

	// A cached key that does not verify may simply be out of date: ask the
	// actor's server and try again, so a key rotation heals itself.
	if err != nil && resolveErr == nil && stored {
		err = httpsig.Verify(r, body, func(keyID string) (string, error) {
			signer, resolveErr = in.published(ctx, keyID)
			stored = false
			return signer.PublicKeyPEM, resolveErr
		}, opts)
	}

	var se *storeError
	switch {
	case errors.As(err, &se):
		return repo.RemoteActor{}, fmt.Errorf("inbound: resolve key: %w", se.err)
	case err != nil:
		return repo.RemoteActor{}, reject(Unauthenticated, err)
	case stored:
		return signer, nil
	}

	// Only now, with a request its key has signed, is the directory's
	// answer written down. Storing on fetch would let anyone fill the
	// table by sending unsigned requests that name actor URLs.
	saved, err := in.store.UpsertRemoteActor(ctx, signer)
	switch {
	case errors.Is(err, repo.ErrRemoteActorConflict):
		// A remote account re-created under a new URI. Which of the two
		// the name belongs to is not ours to decide here, and no retry
		// will change it: tell the sender to stop (403), not to come back
		// (5xx).
		return repo.RemoteActor{}, reject(Forbidden, err)
	case err != nil:
		return repo.RemoteActor{}, fmt.Errorf("inbound: store actor: %w", err)
	}
	return saved, nil
}

// storeError marks a key resolution failure as ours (the store), as opposed
// to the remote's (its actor document is missing, unreachable or invalid).
type storeError struct{ err error }

func (e *storeError) Error() string { return e.err.Error() }

// keyOwner returns the actor owning keyID: the cached copy (stored) when it
// is fresh and publishes that key id, the directory's answer otherwise.
func (in *Inbox) keyOwner(ctx context.Context, keyID string) (actor repo.RemoteActor, stored bool, err error) {
	hit, err := in.store.FindRemoteActorByURI(ctx, remotefetch.KeyOwnerURI(keyID))
	switch {
	case errors.Is(err, repo.ErrNotFound):
	case err != nil:
		return repo.RemoteActor{}, false, &storeError{err}
	// fetched_at is the store's clock, Now is ours. If they disagree so
	// that the copy seems to come from the future it counts as fresh; no
	// skew can turn this comparison into a fetch per request, because
	// fetches are paced by lookup, on our clock alone.
	case hit.PublicKeyID == keyID && in.now().Sub(hit.FetchedAt) < keyTTL:
		return hit, true, nil
	}
	actor, err = in.published(ctx, keyID)
	return actor, false, err
}

// published returns the actor that, according to its own server, publishes
// keyID.
func (in *Inbox) published(ctx context.Context, keyID string) (repo.RemoteActor, error) {
	actor, err := in.lookup(ctx, remotefetch.KeyOwnerURI(keyID))
	if err != nil {
		return repo.RemoteActor{}, err
	}
	if actor.PublicKeyID != keyID {
		return repo.RemoteActor{}, fmt.Errorf("actor %q publishes key %q, not %q", actor.ActorURI, actor.PublicKeyID, keyID)
	}
	return actor, nil
}

// lookup asks the directory for the actor at actorURI, at most once per
// lookupInterval: within it the previous answer, good or bad, is given
// again. This is what bounds the outbound requests unauthenticated senders
// can cause, whether they name a missing actor, a wrong key id or a real
// actor with a bad signature.
//
// The directory's answer depends only on actorURI, so a sender cannot plant
// an answer for someone else's actor: asking for a key the actor does not
// have still remembers the actor's real document.
func (in *Inbox) lookup(ctx context.Context, actorURI string) (repo.RemoteActor, error) {
	now := in.now()
	if l, ok := in.lookups.get(actorURI, now); ok {
		return l.actor, l.err
	}
	actor, err := in.directory.Actor(ctx, actorURI)
	if err != nil && ctx.Err() != nil {
		// Our own request was cancelled (the sender hung up). That says
		// nothing about the actor's server.
		return repo.RemoteActor{}, err
	}
	in.lookups.put(actorURI, lookup{at: now, actor: actor, err: err}, now)
	return actor, err
}
