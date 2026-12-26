package delivery_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/federation-svc/internal/delivery"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/fedtest"
	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

const (
	author   = "kenny"
	authorID = int64(7)
	postID   = int64(1)
	postURI  = "https://plaza.test/posts/01HZXAMPLE"
)

// outbound is a Plaza instance's outbound side on the in-memory store, with
// one local author who has one post.
type outbound struct {
	store *repo.Memory
	ids   identity.Local
	clock *fakeClock
}

func newOutbound(t *testing.T) *outbound {
	t.Helper()
	ids, err := identity.New("https://plaza.test", "plaza.test")
	if err != nil {
		t.Fatal(err)
	}
	clock := &fakeClock{now: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)}
	store := repo.NewMemory()
	store.SetClock(clock.Now)
	store.AddLocalActor(repo.LocalActor{
		ID:            authorID,
		Username:      author,
		DisplayName:   "Kenny",
		PrivateKeyPEM: fedtest.PrivatePEM(fedtest.Key(t, 0)),
		PublicKeyPEM:  fedtest.PublicPEM(t, fedtest.Key(t, 0)),
	})
	store.AddLocalPost(repo.LocalPost{
		ID:         postID,
		ActivityID: postURI,
		ActorID:    authorID,
		Username:   author,
		Content:    "<p>hello fediverse</p>",
		CreatedAt:  time.Date(2026, 3, 1, 11, 59, 0, 0, time.UTC),
	})
	return &outbound{store: store, ids: ids, clock: clock}
}

// follow makes a remote actor with the given inboxes follow the author.
func (o *outbound) follow(actorURI, inbox, sharedInbox string) {
	o.store.AddRemoteFollower(authorID, repo.DeliveryTarget{
		ActorURI: actorURI, Inbox: inbox, SharedInbox: sharedInbox,
	})
}

// postCreated is the event post-svc emits for the author's post.
func postCreated(visibility string) events.PostCreated {
	return events.PostCreated{Post: events.Post{
		ID:         postID,
		ActivityID: postURI,
		ActorKind:  "local",
		ActorID:    authorID,
		Visibility: visibility,
	}}
}

// insecure is the egress policy of these tests: the remote inboxes are
// httptest servers, plain http on loopback.
var insecure = egress.Policy{AllowInsecure: true}

func (o *outbound) enqueuer(store delivery.Store) *delivery.Enqueuer {
	return delivery.NewEnqueuer(store, o.ids, insecure, zap.NewNop())
}

// enqueue runs the event through the Enqueuer and fails the test on error.
func (o *outbound) enqueue(t *testing.T, evt events.PostCreated) {
	t.Helper()
	if err := o.enqueuer(o.store).OnPostCreated(context.Background(), evt); err != nil {
		t.Fatalf("OnPostCreated: %v", err)
	}
}

// fakeClock is the in-memory store's clock, moved by hand so tests can make
// a backoff elapse without waiting for it.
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

// eventually polls cond until it holds, failing the test after a few seconds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
