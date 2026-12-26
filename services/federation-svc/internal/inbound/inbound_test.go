package inbound_test

import (
	"bytes"
	"context"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/pkg/httpsig"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/fedtest"
	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
	"github.com/kenny0302/plaza/services/federation-svc/internal/inbound"
	"github.com/kenny0302/plaza/services/federation-svc/internal/remotefetch"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

const inboxURL = "http://plaza.test/inbox"

// plaza is the inbound module on the in-memory store, with a recording
// publisher, a directory allowed to reach the httptest remotes, and one
// hand-moved clock shared by the module and the store.
type plaza struct {
	store *repo.Memory
	inbox *inbound.Inbox
	clock *fakeClock

	mu         sync.Mutex
	published  []*events.InboxReceived
	publishErr error
	onPublish  func()
}

func newPlaza(t *testing.T) *plaza {
	t.Helper()
	p := &plaza{store: repo.NewMemory(), clock: &fakeClock{now: time.Now()}}
	p.store.SetClock(p.clock.Now)
	p.inbox = p.inboxOn(p.store)
	return p
}

// inboxOn builds the module over another store adapter (a failing one).
func (p *plaza) inboxOn(store inbound.Store) *inbound.Inbox {
	return p.inboxWith(store, remotefetch.New(http.DefaultTransport, remotefetch.Options{
		Egress: egress.Policy{AllowInsecure: true},
	}), "https://plaza.test", "plaza.test")
}

func (p *plaza) inboxWith(store inbound.Store, directory *remotefetch.Fetcher, baseURL, domain string) *inbound.Inbox {
	ids, err := identity.New(baseURL, domain)
	if err != nil {
		panic(err)
	}
	return inbound.New(inbound.Config{
		Store:     store,
		Directory: directory,
		Publish:   p.publish,
		Hosts:     ids.Hosts(),
		Log:       zap.NewNop(),
		Now:       p.clock.Now,
	})
}

func (p *plaza) publish(_ context.Context, evt events.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.publishErr != nil {
		return p.publishErr
	}
	p.published = append(p.published, evt.(*events.InboxReceived))
	if p.onPublish != nil {
		p.onPublish()
	}
	return nil
}

func (p *plaza) failPublish(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publishErr = err
}

func (p *plaza) events() []*events.InboxReceived {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]*events.InboxReceived(nil), p.published...)
}

// signedBy is a delivery from name on remote, signed with key and dated by
// the test's clock.
func (p *plaza) signedBy(t *testing.T, remote *fedtest.Remote, name string, key *rsa.PrivateKey, body []byte) *http.Request {
	t.Helper()
	return p.signedPost(t, inboxURL, remote.KeyID(name), key, body)
}

func (p *plaza) signedPost(t *testing.T, target, keyID string, key *rsa.PrivateKey, body []byte) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	r.Header.Set("Date", p.clock.Now().UTC().Format(http.TimeFormat))
	if err := httpsig.Sign(r, keyID, key, body); err != nil {
		t.Fatalf("sign: %v", err)
	}
	return r
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func activity(id, typ, actor string) []byte {
	b, err := json.Marshal(map[string]any{
		"@context": "https://www.w3.org/ns/activitystreams",
		"id":       id,
		"type":     typ,
		"actor":    actor,
		"object":   "https://plaza.test/users/kenny",
	})
	if err != nil {
		panic(err)
	}
	return b
}

// follow is a Follow activity from name on remote, with an id of its own.
func follow(remote *fedtest.Remote, name string, n int) []byte {
	return activity(fmt.Sprintf("%s/activities/%d", remote.URL, n), "Follow", remote.ActorURI(name))
}

func wantAccepted(t *testing.T, got inbound.Received, err error) inbound.Received {
	t.Helper()
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	return got
}

func wantRejected(t *testing.T, err error, reason inbound.Reason) {
	t.Helper()
	var rej *inbound.Rejection
	if !errors.As(err, &rej) {
		t.Fatalf("Receive error = %v, want a rejection (%v)", err, reason)
	}
	if rej.Reason != reason {
		t.Fatalf("rejected as %v (%v), want %v", rej.Reason, rej.Err, reason)
	}
}

func TestSignedActivityIsVerifiedPublishedAndRecorded(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	body := follow(remote, "alice", 1)

	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, body))
	got = wantAccepted(t, got, err)

	if got.Replayed {
		t.Error("first sight of an activity reported as a replay")
	}
	if got.Signer.ActorURI != remote.ActorURI("alice") || got.Activity.Actor != remote.ActorURI("alice") {
		t.Errorf("signer = %q, actor = %q", got.Signer.ActorURI, got.Activity.Actor)
	}
	if got.Activity.Type != "Follow" || got.Activity.ID != remote.URL+"/activities/1" {
		t.Errorf("activity = %s %q", got.Activity.Type, got.Activity.ID)
	}

	evts := p.events()
	if len(evts) != 1 {
		t.Fatalf("published %d events, want 1", len(evts))
	}
	evt := evts[0]
	if evt.ActivityID != got.Activity.ID || evt.ActivityType != "Follow" || evt.Actor != remote.ActorURI("alice") {
		t.Errorf("event = %+v", evt)
	}
	if !bytes.Equal(evt.Body, body) {
		t.Errorf("event body is not the activity as received")
	}
	if evt.Subject() != events.SubjectInboxReceived {
		t.Errorf("event subject = %q", evt.Subject())
	}
	if _, cached := p.store.RemoteActors()[remote.ActorURI("alice")]; !cached {
		t.Error("the signer was not cached")
	}
}

func TestUnsignedOrBadlySignedRequestIsUnauthenticated(t *testing.T) {
	remote := fedtest.NewRemote(t)
	key, otherKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	remote.Publish(t, "alice", key)
	body := follow(remote, "alice", 1)

	cases := map[string]func(t *testing.T, p *plaza) *http.Request{
		"no signature": func(t *testing.T, p *plaza) *http.Request {
			r := p.signedBy(t, remote, "alice", key, body)
			r.Header.Del("Signature")
			return r
		},
		"signed with a key the actor does not publish": func(t *testing.T, p *plaza) *http.Request {
			return p.signedBy(t, remote, "alice", otherKey, body)
		},
		"body changed after signing": func(t *testing.T, p *plaza) *http.Request {
			r := p.signedBy(t, remote, "alice", key, body)
			return withBody(r, follow(remote, "alice", 2))
		},
		"body and digest changed after signing": func(t *testing.T, p *plaza) *http.Request {
			forged := follow(remote, "alice", 2)
			r := p.signedBy(t, remote, "alice", key, body)
			r.Header.Set("Digest", p.signedBy(t, remote, "alice", key, forged).Header.Get("Digest"))
			return withBody(r, forged)
		},
		"signed for another path": func(t *testing.T, p *plaza) *http.Request {
			r := p.signedPost(t, "http://plaza.test/users/kenny/inbox", remote.KeyID("alice"), key, body)
			r.URL.Path = "/inbox"
			return r
		},
		"signed long ago": func(t *testing.T, p *plaza) *http.Request {
			r := p.signedBy(t, remote, "alice", key, body)
			p.clock.Advance(48 * time.Hour)
			return r
		},
		"actor document does not exist": func(t *testing.T, p *plaza) *http.Request {
			return p.signedBy(t, remote, "nobody", key, body)
		},
		// The actor is real and the signature is by its key, but the key
		// id named is not the one the actor publishes.
		"key id the actor does not publish": func(t *testing.T, p *plaza) *http.Request {
			return p.signedPost(t, inboxURL, remote.ActorURI("alice")+"#other-key", key, body)
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			p := newPlaza(t)

			_, err := p.inbox.Receive(build(t, p))

			wantRejected(t, err, inbound.Unauthenticated)
			if n := len(p.events()); n != 0 {
				t.Errorf("published %d events for an unauthenticated request", n)
			}
			if rows := p.store.RemoteActors(); len(rows) != 0 {
				t.Errorf("an unauthenticated request stored %d remote actors", len(rows))
			}
		})
	}
}

// Invariant: the actor whose key verified the signature is the activity's
// actor. A validly signed request used to be accepted whoever it named.
func TestSignerCannotSpeakForAnotherActor(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	aliceKey, malloryKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	remote.Publish(t, "alice", aliceKey)
	remote.Publish(t, "mallory", malloryKey)
	body := follow(remote, "alice", 1) // names alice...

	_, err := p.inbox.Receive(p.signedBy(t, remote, "mallory", malloryKey, body)) // ...signed by mallory

	wantRejected(t, err, inbound.Forbidden)
	if n := len(p.events()); n != 0 {
		t.Fatalf("published %d events for an impersonated actor", n)
	}

	// The forgery left no trace: alice's real activity is still new.
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", aliceKey, body))
	if got = wantAccepted(t, got, err); got.Replayed {
		t.Error("the rejected forgery was recorded as processed")
	}
}

// Processed activities are remembered by id, so an actor must not be able to
// use up ids that belong to another server.
func TestActivityIDMustBelongToSignersHost(t *testing.T) {
	p := newPlaza(t)
	victim, attacker := fedtest.NewRemote(t), fedtest.NewRemote(t)
	aliceKey, malloryKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	victim.Publish(t, "alice", aliceKey)
	attacker.Publish(t, "mallory", malloryKey)
	stolenID := victim.URL + "/activities/1"

	_, err := p.inbox.Receive(p.signedBy(t, attacker, "mallory", malloryKey,
		activity(stolenID, "Follow", attacker.ActorURI("mallory"))))

	wantRejected(t, err, inbound.Forbidden)

	got, err := p.inbox.Receive(p.signedBy(t, victim, "alice", aliceKey,
		activity(stolenID, "Follow", victim.ActorURI("alice"))))
	if got = wantAccepted(t, got, err); got.Replayed {
		t.Error("another server's actor burned this activity id")
	}
	if n := len(p.events()); n != 1 {
		t.Errorf("published %d events, want only the genuine one", n)
	}
}

// Invariant: a fetched actor document is only believed (and cached) if it
// is the document of the key being resolved. An attacker used to be able to
// serve, at their own URL, a document claiming a victim's id with the
// attacker's key; it was cached under the victim's URI and trusted.
func TestForgedActorDocumentIsNeitherTrustedNorCached(t *testing.T) {
	p := newPlaza(t)
	victim, attacker := fedtest.NewRemote(t), fedtest.NewRemote(t)
	aliceKey, malloryKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	victim.Publish(t, "alice", aliceKey)

	forged := attacker.Document(t, "mallory", malloryKey)
	forged.ID = victim.ActorURI("alice")
	forged.PublicKey.Owner = victim.ActorURI("alice")
	attacker.Serve(t, "mallory", forged)

	// Signed with the attacker's key under the attacker's key id, naming
	// the victim as actor.
	body := activity(victim.URL+"/activities/1", "Follow", victim.ActorURI("alice"))
	_, err := p.inbox.Receive(p.signedBy(t, attacker, "mallory", malloryKey, body))

	wantRejected(t, err, inbound.Unauthenticated)
	if cached := p.store.RemoteActors(); len(cached) != 0 {
		t.Fatalf("a forged actor document was cached: %+v", cached)
	}
	if n := len(p.events()); n != 0 {
		t.Fatalf("published %d events on the strength of a forged document", n)
	}

	// The victim's key is still the one their own server publishes.
	got, err := p.inbox.Receive(p.signedBy(t, victim, "alice", aliceKey, body))
	wantAccepted(t, got, err)
	if pem := p.store.RemoteActors()[victim.ActorURI("alice")].PublicKeyPEM; pem != fedtest.PublicPEM(t, aliceKey) {
		t.Error("the victim is cached with a key that is not theirs")
	}
}

// A cache row written before the document checks existed may hold an
// attacker's key under the victim's URI. It is recognisable (it carries the
// attacker's key id), is not used, and is replaced by the real document.
func TestPoisonedCacheRowIsNotTrustedAndIsReplaced(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	aliceKey, malloryKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	remote.Publish(t, "alice", aliceKey)
	_, err := p.store.UpsertRemoteActor(context.Background(), repo.RemoteActor{
		ActorURI:     remote.ActorURI("alice"),
		Username:     "alice",
		Domain:       remote.Host(),
		InboxURL:     remote.ActorURI("alice") + "/inbox",
		PublicKeyID:  "http://evil.example/users/mallory#main-key",
		PublicKeyPEM: fedtest.PublicPEM(t, malloryKey),
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = p.inbox.Receive(p.signedBy(t, remote, "alice", malloryKey, follow(remote, "alice", 1)))
	wantRejected(t, err, inbound.Unauthenticated)

	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", aliceKey, follow(remote, "alice", 2)))
	wantAccepted(t, got, err)
	if row := p.store.RemoteActors()[remote.ActorURI("alice")]; row.PublicKeyPEM != fedtest.PublicPEM(t, aliceKey) {
		t.Error("the poisoned cache row was not replaced by the actor's real key")
	}
}

// Invariant: a cached key is trusted for 24h, then confirmed with the
// actor's server again. It used to be trusted forever.
func TestCachedKeyIsUsedWhileFreshAndRefetchedWhenStale(t *testing.T) {
	cases := []struct {
		name        string
		age         time.Duration
		wantFetches int
	}{
		{"fresh", 23 * time.Hour, 1},
		{"stale", 25 * time.Hour, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newPlaza(t)
			remote := fedtest.NewRemote(t)
			key := fedtest.Key(t, 1)
			remote.Publish(t, "alice", key)
			got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 1)))
			wantAccepted(t, got, err)

			p.clock.Advance(tc.age)
			got, err = p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 2)))
			wantAccepted(t, got, err)

			if n := remote.Fetches("alice"); n != tc.wantFetches {
				t.Errorf("actor document fetched %d times, want %d", n, tc.wantFetches)
			}
		})
	}
}

// A stale cached key whose actor has since disappeared is not trusted.
func TestStaleKeyOfVanishedActorIsRejected(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 1)))
	wantAccepted(t, got, err)

	p.clock.Advance(25 * time.Hour)
	gone := remote.Document(t, "alice", key)
	gone.PublicKey.PublicKeyPEM = "" // the server no longer vouches for a key
	remote.Serve(t, "alice", gone)

	_, err = p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 2)))

	wantRejected(t, err, inbound.Unauthenticated)
}

// Invariant: when the remote rotates its key, the first activity signed
// with the new key heals the cache instead of being rejected until the TTL.
func TestKeyRotationHealsOnVerificationFailure(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	oldKey, newKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	remote.Publish(t, "alice", oldKey)
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", oldKey, follow(remote, "alice", 1)))
	wantAccepted(t, got, err)

	p.clock.Advance(time.Hour)
	remote.Publish(t, "alice", newKey) // alice's server rotates her key

	got, err = p.inbox.Receive(p.signedBy(t, remote, "alice", newKey, follow(remote, "alice", 2)))
	wantAccepted(t, got, err)
	if n := remote.Fetches("alice"); n != 2 {
		t.Errorf("actor document fetched %d times, want 2 (first sight, then the rotation)", n)
	}
	if n := len(p.events()); n != 2 {
		t.Errorf("published %d events, want 2", n)
	}
	if pem := p.store.RemoteActors()[remote.ActorURI("alice")].PublicKeyPEM; pem != fedtest.PublicPEM(t, newKey) {
		t.Error("the cache still holds the old key")
	}

	// The old key is dead from here on.
	_, err = p.inbox.Receive(p.signedBy(t, remote, "alice", oldKey, follow(remote, "alice", 3)))
	wantRejected(t, err, inbound.Unauthenticated)
}

// Unauthenticated requests must not buy unbounded work. Whatever a request
// that fails to verify names, it costs at most one fetch of that actor's
// document per minute, and never a stored row.

// rejects sends n requests made by build and expects each to be rejected as
// unauthenticated.
func (p *plaza) rejects(t *testing.T, n int, build func() *http.Request) {
	t.Helper()
	for i := 0; i < n; i++ {
		_, err := p.inbox.Receive(build())
		wantRejected(t, err, inbound.Unauthenticated)
	}
}

// Naming a real actor that is not cached, with a signature that is not its
// own. The fetched document used to be stored before the signature was
// looked at: up to 1 MiB of remote-chosen text per unsigned request.
func TestUnverifiedRequestsFetchOnceAndStoreNothing(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key, wrongKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	remote.Publish(t, "alice", key)

	p.rejects(t, 5, func() *http.Request {
		return p.signedBy(t, remote, "alice", wrongKey, follow(remote, "alice", 1))
	})

	if n := remote.Fetches("alice"); n != 1 {
		t.Errorf("actor document fetched %d times for 5 bad requests, want 1", n)
	}
	if rows := p.store.RemoteActors(); len(rows) != 0 {
		t.Errorf("%d remote actors stored on the strength of unverified requests", len(rows))
	}

	// The remembered document is as good as a fetched one: the actor's own
	// request verifies against it, and only then is the actor stored.
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 1)))
	wantAccepted(t, got, err)
	if n, rows := remote.Fetches("alice"), len(p.store.RemoteActors()); n != 1 || rows != 1 {
		t.Errorf("after the genuine request: %d fetches, %d stored actors; want 1 and 1", n, rows)
	}
}

// Naming a cached actor with a bad signature: the "maybe the key was
// rotated" refetch happens once per minute, not once per request.
func TestBadSignaturesDoNotCauseRepeatedRefetches(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key, wrongKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	remote.Publish(t, "alice", key)
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 1)))
	wantAccepted(t, got, err)
	bad := func() *http.Request {
		return p.signedBy(t, remote, "alice", wrongKey, follow(remote, "alice", 2))
	}

	p.rejects(t, 5, bad)
	if n := remote.Fetches("alice"); n != 1 {
		t.Errorf("actor document fetched %d times, want 1 (it was fetched seconds ago)", n)
	}

	p.clock.Advance(2 * time.Minute)
	p.rejects(t, 5, bad)
	if n := remote.Fetches("alice"); n != 2 {
		t.Errorf("actor document fetched %d times, want 2 (one refetch for 5 bad requests)", n)
	}
	if rows := p.store.RemoteActors(); len(rows) != 1 || rows[remote.ActorURI("alice")].PublicKeyPEM != fedtest.PublicPEM(t, key) {
		t.Errorf("bad requests changed the stored actors: %+v", rows)
	}
}

// Naming a cached actor under a key id it does not publish. This path used
// to refetch on every request.
func TestUnknownKeyIDOfCachedActorIsNotRefetchedPerRequest(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 1)))
	wantAccepted(t, got, err)
	p.clock.Advance(2 * time.Minute)

	p.rejects(t, 5, func() *http.Request {
		return p.signedPost(t, inboxURL, remote.ActorURI("alice")+"#other", key, follow(remote, "alice", 2))
	})

	if n := remote.Fetches("alice"); n != 2 {
		t.Errorf("actor document fetched %d times, want 2 (first sight, then once for 5 requests)", n)
	}
	// And the genuine key still works straight from the cache.
	got, err = p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 3)))
	wantAccepted(t, got, err)
}

// Naming an actor that does not exist (or whose document is refused): the
// failure is remembered for a minute.
func TestFailedLookupIsRememberedBriefly(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	bad := func() *http.Request {
		return p.signedBy(t, remote, "ghost", key, follow(remote, "ghost", 1))
	}

	p.rejects(t, 5, bad)
	if n := remote.Fetches("ghost"); n != 1 {
		t.Errorf("missing actor fetched %d times for 5 requests, want 1", n)
	}

	// Not forever: once the actor exists, it is found within the minute.
	remote.Publish(t, "ghost", key)
	p.clock.Advance(61 * time.Second)
	got, err := p.inbox.Receive(bad())
	wantAccepted(t, got, err)
	if n := remote.Fetches("ghost"); n != 2 {
		t.Errorf("actor fetched %d times, want 2", n)
	}
}

// A sender cannot make us forget, or mis-remember, somebody else's actor:
// asking for a key id alice does not have still leaves alice's real document
// remembered, so her own request right after needs no fetch and verifies.
func TestWrongKeyIDCannotBlockTheRealActor(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	aliceKey, malloryKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	remote.Publish(t, "alice", aliceKey)

	p.rejects(t, 3, func() *http.Request {
		return p.signedPost(t, inboxURL, remote.ActorURI("alice")+"#bogus", malloryKey, follow(remote, "alice", 1))
	})

	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", aliceKey, follow(remote, "alice", 1)))
	wantAccepted(t, got, err)
	if n := remote.Fetches("alice"); n != 1 {
		t.Errorf("actor document fetched %d times, want 1", n)
	}
}

// The pacing of fetches keeps time by our own clock only. Whichever way the
// database's clock is off (fetched_at in the future, or so far in the past
// that every cached copy looks stale), bad requests still cost one fetch.
func TestFetchPacingSurvivesClockSkewWithTheStore(t *testing.T) {
	for name, skew := range map[string]time.Duration{
		"store clock ahead":  2 * time.Hour,
		"store clock behind": -48 * time.Hour,
	} {
		t.Run(name, func(t *testing.T) {
			p := newPlaza(t)
			p.store.SetClock(func() time.Time { return p.clock.Now().Add(skew) })
			remote := fedtest.NewRemote(t)
			key, wrongKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
			remote.Publish(t, "alice", key)
			got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 1)))
			wantAccepted(t, got, err)

			p.rejects(t, 5, func() *http.Request {
				return p.signedBy(t, remote, "alice", wrongKey, follow(remote, "alice", 2))
			})
			for i := 3; i < 6; i++ {
				got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", i)))
				wantAccepted(t, got, err)
			}

			if n := remote.Fetches("alice"); n != 1 {
				t.Errorf("actor document fetched %d times, want 1", n)
			}
		})
	}
}

// Invariant: an activity is recorded as processed only once it has been
// published. Recording first lost the activity for good when the publish
// failed: the answer was 202 and the sender's retry was dropped as a replay.
func TestFailedPublishIsNotRecordedSoTheRetryIsProcessed(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	body := follow(remote, "alice", 1)
	busDown := errors.New("nats: no servers available")
	p.failPublish(busDown)

	_, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, body))

	var rej *inbound.Rejection
	if !errors.Is(err, busDown) || errors.As(err, &rej) {
		t.Fatalf("Receive = %v, want the publish failure as a failure on our side", err)
	}

	p.failPublish(nil) // the bus is back; the sender retries
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, body))
	if got = wantAccepted(t, got, err); got.Replayed {
		t.Fatal("the retry was treated as a replay: the activity is lost")
	}
	if n := len(p.events()); n != 1 {
		t.Fatalf("published %d events, want 1", n)
	}
}

func TestReplayIsAcknowledgedWithoutPublishingAgain(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	body := follow(remote, "alice", 1)
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, body))
	wantAccepted(t, got, err)

	got, err = p.inbox.Receive(p.signedBy(t, remote, "alice", key, body))

	if got = wantAccepted(t, got, err); !got.Replayed {
		t.Error("second delivery of the same activity not reported as a replay")
	}
	if n := len(p.events()); n != 1 {
		t.Errorf("published %d events, want 1", n)
	}
}

// brokenStore is the in-memory store with failures switched on per method.
type brokenStore struct {
	*repo.Memory
	failRecord error
	failFind   error
	failCheck  error
}

func (s *brokenStore) MarkInboxProcessed(ctx context.Context, id, typ string) (bool, error) {
	if s.failRecord != nil {
		return false, s.failRecord
	}
	// Like a real database call, and unlike the in-memory adapter, refuse
	// to work on a cancelled context.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.Memory.MarkInboxProcessed(ctx, id, typ)
}

func (s *brokenStore) FindRemoteActorByURI(ctx context.Context, uri string) (repo.RemoteActor, error) {
	if s.failFind != nil {
		return repo.RemoteActor{}, s.failFind
	}
	return s.Memory.FindRemoteActorByURI(ctx, uri)
}

func (s *brokenStore) InboxProcessed(ctx context.Context, id string) (bool, error) {
	if s.failCheck != nil {
		return false, s.failCheck
	}
	return s.Memory.InboxProcessed(ctx, id)
}

// If the record cannot be written after a successful publish, the activity
// is accepted all the same; a later copy is published again under the same
// event id, so the broker can drop it as a duplicate.
func TestPublishedButUnrecordedActivityIsRepublishedUnderTheSameEventID(t *testing.T) {
	p := newPlaza(t)
	store := &brokenStore{Memory: p.store, failRecord: errors.New("connection reset")}
	inbox := p.inboxOn(store)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	body := follow(remote, "alice", 1)

	got, err := inbox.Receive(p.signedBy(t, remote, "alice", key, body))
	wantAccepted(t, got, err)
	got, err = inbox.Receive(p.signedBy(t, remote, "alice", key, body))
	wantAccepted(t, got, err)

	evts := p.events()
	if len(evts) != 2 {
		t.Fatalf("published %d events, want 2", len(evts))
	}
	if evts[0].EventID == "" || evts[0].EventID != evts[1].EventID {
		t.Errorf("event ids %q and %q: copies of one activity must share an id", evts[0].EventID, evts[1].EventID)
	}

	// Different activities do not collide.
	got, err = inbox.Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 2)))
	wantAccepted(t, got, err)
	if other := p.events()[2].EventID; other == evts[0].EventID {
		t.Errorf("two activities share event id %q", other)
	}
}

// A failure of our own store is ours to own up to: the sender is told to
// retry, not that its signature is bad.
func TestStoreFailureIsNotARejection(t *testing.T) {
	down := errors.New("pool exhausted")
	cases := map[string]func(*brokenStore){
		"reading the key cache": func(s *brokenStore) { s.failFind = down },
		"checking for a replay": func(s *brokenStore) { s.failCheck = down },
	}
	for name, breakIt := range cases {
		t.Run(name, func(t *testing.T) {
			p := newPlaza(t)
			store := &brokenStore{Memory: p.store}
			breakIt(store)
			remote := fedtest.NewRemote(t)
			key := fedtest.Key(t, 1)
			remote.Publish(t, "alice", key)

			_, err := p.inboxOn(store).Receive(p.signedBy(t, remote, "alice", key, follow(remote, "alice", 1)))

			var rej *inbound.Rejection
			if !errors.Is(err, down) || errors.As(err, &rej) {
				t.Fatalf("Receive = %v, want the store failure as a failure on our side", err)
			}
			if n := len(p.events()); n != 0 {
				t.Errorf("published %d events", n)
			}
		})
	}
}

func TestMalformedActivityIsRejected(t *testing.T) {
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	alice := remote.ActorURI("alice")

	cases := map[string][]byte{
		"not JSON": []byte(`<activity/>`),
		"no id":    activity("", "Follow", alice),
		"no type":  activity(remote.URL+"/activities/1", "", alice),
		"no actor": activity(remote.URL+"/activities/1", "Follow", ""),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			p := newPlaza(t)

			_, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, body))

			wantRejected(t, err, inbound.Malformed)
			if n := len(p.events()); n != 0 {
				t.Errorf("published %d events", n)
			}
		})
	}
}

// An oversized body is refused outright, before any key is fetched for it.
func TestOversizedBodyIsRejectedBeforeAnyFetch(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	body := bytes.Repeat([]byte("x"), inbound.MaxBodyBytes+1)

	_, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, body))

	wantRejected(t, err, inbound.TooLarge)
	if n := remote.Fetches("alice"); n != 0 {
		t.Errorf("fetched the actor document %d times for an oversized request", n)
	}

	// Exactly at the limit is still read in full (and then fails on its
	// own merits: it is not an activity).
	atLimit := bytes.Repeat([]byte("x"), inbound.MaxBodyBytes)
	_, err = p.inbox.Receive(p.signedBy(t, remote, "alice", key, atLimit))
	wantRejected(t, err, inbound.Malformed)
}

func withBody(r *http.Request, body []byte) *http.Request {
	out := httptest.NewRequest(r.Method, r.URL.String(), bytes.NewReader(body))
	out.Header = r.Header
	return out
}

// The publish is the point of no return: the event is on the bus. If the
// sender hangs up right then, the activity must still be recorded as
// processed, or its retry would be published a second time.
func TestActivityIsRecordedEvenIfTheSenderHangsUpAfterPublish(t *testing.T) {
	p := newPlaza(t)
	inbox := p.inboxOn(&brokenStore{Memory: p.store})
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	body := follow(remote, "alice", 1)

	ctx, hangUp := context.WithCancel(context.Background())
	defer hangUp()
	p.onPublish = hangUp // the connection drops as soon as the event is out
	got, err := inbox.Receive(p.signedBy(t, remote, "alice", key, body).WithContext(ctx))
	wantAccepted(t, got, err)
	p.onPublish = nil

	got, err = inbox.Receive(p.signedBy(t, remote, "alice", key, body))
	if got = wantAccepted(t, got, err); !got.Replayed {
		t.Error("the activity was not recorded as processed after the sender hung up")
	}
	if n := len(p.events()); n != 1 {
		t.Errorf("published %d events, want 1", n)
	}
}

// A request signed for another server is validly signed: the signature
// covers the Host it was sent to, which is not ours. Replayed to our inbox
// (same path, inside the clock-skew window) it used to be accepted.
func TestRequestSignedForAnotherServerIsRejected(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	body := follow(remote, "alice", 1)

	// What alice's server sent to other.example, captured and sent to us:
	// the Host header has to stay as signed, or the signature breaks.
	replayed := p.signedPost(t, "http://other.example/inbox", remote.KeyID("alice"), key, body)

	_, err := p.inbox.Receive(replayed)

	wantRejected(t, err, inbound.Unauthenticated)
	if n := len(p.events()); n != 0 {
		t.Errorf("published %d events for a request addressed to another server", n)
	}
	if n := remote.Fetches("alice"); n != 0 {
		t.Errorf("fetched the actor %d times for a request addressed to another server", n)
	}
}

// The names an instance answers to come from its configuration. Dev runs on
// http://plaza.localhost:8081 with senders connecting directly; production
// sits behind the default port.
func TestRequestAddressedToAnyOfOurHostsIsAccepted(t *testing.T) {
	cases := []struct {
		baseURL, domain string
		targets         []string
	}{
		{"http://plaza.localhost:8081", "plaza.localhost", []string{
			"http://plaza.localhost:8081/inbox",
			"http://PLAZA.localhost:8081/users/kenny/inbox",
		}},
		{"https://social.plaza.example", "plaza.example", []string{
			"http://social.plaza.example/inbox",
			"http://social.plaza.example:443/inbox",
			"http://plaza.example/inbox",
		}},
	}
	for _, tc := range cases {
		for i, target := range tc.targets {
			p := newPlaza(t)
			inbox := p.inboxWith(p.store, remotefetch.New(http.DefaultTransport, remotefetch.Options{
				Egress: egress.Policy{AllowInsecure: true},
			}), tc.baseURL, tc.domain)
			remote := fedtest.NewRemote(t)
			key := fedtest.Key(t, 1)
			remote.Publish(t, "alice", key)

			_, err := inbox.Receive(p.signedPost(t, target, remote.KeyID("alice"), key, follow(remote, "alice", i)))

			if err != nil {
				t.Errorf("%s: request to %s rejected: %v", tc.baseURL, target, err)
			}
		}
	}
}

// remote_actors is unique on username@domain. A remote account deleted and
// re-created under a new actor URI collides with its old row. That is not a
// failure of ours to retry into (it used to be a 503, forever): the sender
// is told to stop, and the old row is left alone.
func TestActorRecreatedUnderNewURIIsRefusedNotRetried(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	oldKey, newKey := fedtest.Key(t, 1), fedtest.Key(t, 2)
	remote.Publish(t, "alice", oldKey)
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", oldKey, follow(remote, "alice", 1)))
	wantAccepted(t, got, err)

	// The same handle, alice@remote, now served under another URI.
	reborn := remote.Document(t, "alice-2", newKey)
	reborn.PreferredUsername = "alice"
	remote.Serve(t, "alice-2", reborn)

	_, err = p.inbox.Receive(p.signedBy(t, remote, "alice-2", newKey, follow(remote, "alice-2", 2)))

	wantRejected(t, err, inbound.Forbidden)
	if !errors.Is(err, repo.ErrRemoteActorConflict) {
		t.Errorf("rejection = %v, want it to carry the conflict", err)
	}
	if n := len(p.events()); n != 1 {
		t.Errorf("published %d events, want only the first actor's", n)
	}
	rows := p.store.RemoteActors()
	if len(rows) != 1 || rows[remote.ActorURI("alice")].PublicKeyPEM != fedtest.PublicPEM(t, oldKey) {
		t.Errorf("the conflict changed the stored actors: %+v", rows)
	}
}

// The body has to travel on inside an event, which has to fit a NATS
// message. 1 MiB bodies were accepted and then failed to publish: a 503 for
// ever instead of a 413.
func TestBodyLimitLeavesRoomForTheEvent(t *testing.T) {
	p := newPlaza(t)
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	remote.Publish(t, "alice", key)
	alice := remote.ActorURI("alice")
	sized := func(n int) []byte {
		b, err := json.Marshal(map[string]any{
			"id": remote.URL + "/activities/big", "type": "Create", "actor": alice, "object": "",
		})
		if err != nil {
			t.Fatal(err)
		}
		pad := n - len(b)
		return bytes.Replace(b, []byte(`"object":""`), []byte(`"object":"`+strings.Repeat("x", pad)+`"`), 1)
	}

	_, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, sized(600<<10)))
	wantRejected(t, err, inbound.TooLarge)

	// The largest accepted activity yields an event well inside 1 MB.
	got, err := p.inbox.Receive(p.signedBy(t, remote, "alice", key, sized(inbound.MaxBodyBytes)))
	wantAccepted(t, got, err)
	evt, err := json.Marshal(p.events()[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(evt) > 1_000_000 {
		t.Errorf("the event for a maximum-size activity is %d bytes, over NATS's 1 MB", len(evt))
	}
}

// strictRemote is a remote server reachable only through an injected
// RoundTripper, under its public https name: the stand-in that lets the
// whole inbound path run under the strict egress policy, which the httptest
// remotes (plain http on loopback) cannot.
type strictRemote struct {
	t    *testing.T
	docs map[string]apub.Actor // by URL
}

func (s strictRemote) RoundTrip(r *http.Request) (*http.Response, error) {
	doc, ok := s.docs[r.URL.String()]
	if !ok {
		return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
	}
	b, err := json.Marshal(doc)
	if err != nil {
		s.t.Fatal(err)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {apub.ContentTypeAS}},
		Body:       io.NopCloser(bytes.NewReader(b)),
	}, nil
}

// The production configuration end to end: strict egress policy, https
// actor on a public name.
func TestStrictEgressEndToEnd(t *testing.T) {
	const actor = "https://remote.example/users/alice"
	key := fedtest.Key(t, 1)
	doc := apub.Actor{
		ID: actor, Type: "Person", PreferredUsername: "alice",
		Inbox:     actor + "/inbox",
		Endpoints: apub.Endpoints{SharedInbox: "https://remote.example/inbox"},
		PublicKey: apub.PublicKey{ID: actor + "#main-key", Owner: actor, PublicKeyPEM: fedtest.PublicPEM(t, key)},
	}
	p := newPlaza(t)
	strict := func(rt http.RoundTripper) *inbound.Inbox {
		return p.inboxWith(p.store, remotefetch.New(rt, remotefetch.Options{}), "https://plaza.test", "plaza.test")
	}

	inbox := strict(strictRemote{t: t, docs: map[string]apub.Actor{actor: doc}})
	body := activity("https://remote.example/activities/1", "Follow", actor)
	got, err := inbox.Receive(p.signedPost(t, inboxURL, actor+"#main-key", key, body))
	got = wantAccepted(t, got, err)
	if got.Signer.ActorURI != actor || got.Signer.SharedInbox != "https://remote.example/inbox" {
		t.Errorf("signer = %+v", got.Signer)
	}
	if n := len(p.events()); n != 1 {
		t.Errorf("published %d events, want 1", n)
	}

	// The same policy, with the real strict transport, against a "remote"
	// that is really on our loopback interface: never contacted.
	internal := fedtest.NewRemote(t)
	internal.Publish(t, "eve", key)
	inbox = strict((egress.Policy{}).Transport())
	_, err = inbox.Receive(p.signedBy(t, internal, "eve", key, follow(internal, "eve", 1)))
	wantRejected(t, err, inbound.Unauthenticated)
	if n := internal.Fetches("eve"); n != 0 {
		t.Errorf("the strict policy let %d requests reach a loopback server", n)
	}
}
