package delivery_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/federation-svc/internal/delivery"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// queuedActivity is the shape of a queued Create{Note} body the tests read.
type queuedActivity struct {
	ID     string   `json:"id"`
	Type   string   `json:"type"`
	Actor  string   `json:"actor"`
	To     []string `json:"to"`
	CC     []string `json:"cc"`
	Object struct {
		ID           string   `json:"id"`
		Type         string   `json:"type"`
		AttributedTo string   `json:"attributedTo"`
		Content      string   `json:"content"`
		To           []string `json:"to"`
		CC           []string `json:"cc"`
	} `json:"object"`
}

func decodeQueued(t *testing.T, body []byte) queuedActivity {
	t.Helper()
	var a queuedActivity
	if err := json.Unmarshal(body, &a); err != nil {
		t.Fatalf("queued body is not JSON: %v", err)
	}
	return a
}

func targetsOf(rows []repo.DeliveryRow) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.TargetInbox
	}
	sort.Strings(out)
	return out
}

func TestPublicPostIsQueuedOncePerInbox(t *testing.T) {
	o := newOutbound(t)
	// Two followers behind one shared inbox, one follower without.
	o.follow("https://big.example/users/a", "https://big.example/users/a/inbox", "https://big.example/inbox")
	o.follow("https://big.example/users/b", "https://big.example/users/b/inbox", "https://big.example/inbox")
	o.follow("https://small.example/users/c", "https://small.example/users/c/inbox", "")

	o.enqueue(t, postCreated("public"))

	rows := o.store.Deliveries()
	want := []string{"https://big.example/inbox", "https://small.example/users/c/inbox"}
	if got := targetsOf(rows); !reflect.DeepEqual(got, want) {
		t.Fatalf("targets = %v, want %v", got, want)
	}

	actor := o.ids.ActorURI(author)
	for _, row := range rows {
		if row.Status != repo.DeliveryPending || row.Attempts != 0 {
			t.Errorf("new delivery is %s with %d attempts", row.Status, row.Attempts)
		}
		if row.ActorURI != actor {
			t.Errorf("delivery actor = %q, want %q", row.ActorURI, actor)
		}
		if row.ActivityID != postURI+"/activity" || row.ActivityType != "Create" {
			t.Errorf("delivery is %s %q", row.ActivityType, row.ActivityID)
		}
		a := decodeQueued(t, row.Body)
		if a.ID != row.ActivityID || a.Type != "Create" {
			t.Errorf("activity is %s %q", a.Type, a.ID)
		}
		if a.Actor != actor || a.Object.AttributedTo != actor {
			t.Errorf("actor = %q, attributedTo = %q, want %q", a.Actor, a.Object.AttributedTo, actor)
		}
		if a.Object.ID != postURI || a.Object.Type != "Note" || a.Object.Content != "<p>hello fediverse</p>" {
			t.Errorf("object = %+v", a.Object)
		}
	}
}

// The two visibilities differ only in which of Public and the followers
// collection is the primary audience. Unlisted used to go out addressed
// exactly like public.
func TestAddressingFollowsVisibility(t *testing.T) {
	cases := []struct {
		visibility string
		to, cc     func(followers string) []string
	}{
		{
			visibility: "public",
			to:         func(string) []string { return []string{apub.PublicCollection} },
			cc:         func(f string) []string { return []string{f} },
		},
		{
			visibility: "unlisted",
			to:         func(f string) []string { return []string{f} },
			cc:         func(string) []string { return []string{apub.PublicCollection} },
		},
	}
	for _, tc := range cases {
		t.Run(tc.visibility, func(t *testing.T) {
			o := newOutbound(t)
			o.follow("https://small.example/users/c", "https://small.example/users/c/inbox", "")

			o.enqueue(t, postCreated(tc.visibility))

			rows := o.store.Deliveries()
			if len(rows) != 1 {
				t.Fatalf("queued %d deliveries, want 1", len(rows))
			}
			a := decodeQueued(t, rows[0].Body)
			followers := o.ids.Followers(author)
			wantTo, wantCC := tc.to(followers), tc.cc(followers)
			if !reflect.DeepEqual(a.To, wantTo) || !reflect.DeepEqual(a.CC, wantCC) {
				t.Errorf("activity to=%v cc=%v, want to=%v cc=%v", a.To, a.CC, wantTo, wantCC)
			}
			if !reflect.DeepEqual(a.Object.To, wantTo) || !reflect.DeepEqual(a.Object.CC, wantCC) {
				t.Errorf("note to=%v cc=%v, want to=%v cc=%v", a.Object.To, a.Object.CC, wantTo, wantCC)
			}
		})
	}
}

// Followers-only federation is deferred: such a post must stay home rather
// than go out with a wider audience than its author chose. The same holds
// for any visibility this code does not know.
func TestFollowersOnlyPostIsNotFederated(t *testing.T) {
	for _, visibility := range []string{"followers", "direct", ""} {
		t.Run(visibility, func(t *testing.T) {
			o := newOutbound(t)
			o.follow("https://small.example/users/c", "https://small.example/users/c/inbox", "")

			o.enqueue(t, postCreated(visibility))

			if n := len(o.store.Deliveries()); n != 0 {
				t.Fatalf("queued %d deliveries for a %q post", n, visibility)
			}
		})
	}
}

func TestRemotePostIsNotFederated(t *testing.T) {
	o := newOutbound(t)
	o.follow("https://small.example/users/c", "https://small.example/users/c/inbox", "")
	evt := postCreated("public")
	evt.Post.ActorKind = "remote"

	o.enqueue(t, evt)

	if n := len(o.store.Deliveries()); n != 0 {
		t.Fatalf("queued %d deliveries for a remote post", n)
	}
}

// A post deleted before its event is handled cannot be federated, and
// redelivering the event will not bring it back: the event is acked.
func TestDeletedPostIsAcked(t *testing.T) {
	o := newOutbound(t)
	o.follow("https://small.example/users/c", "https://small.example/users/c/inbox", "")
	evt := postCreated("public")
	evt.Post.ID = 404

	o.enqueue(t, evt)

	if n := len(o.store.Deliveries()); n != 0 {
		t.Fatalf("queued %d deliveries for a missing post", n)
	}
}

// At-least-once event delivery means the same PostCreated can arrive twice.
func TestRedeliveredEventDoesNotQueueTwice(t *testing.T) {
	o := newOutbound(t)
	o.follow("https://big.example/users/a", "https://big.example/users/a/inbox", "https://big.example/inbox")
	o.follow("https://small.example/users/c", "https://small.example/users/c/inbox", "")

	o.enqueue(t, postCreated("public"))
	o.enqueue(t, postCreated("public"))

	if n := len(o.store.Deliveries()); n != 2 {
		t.Fatalf("queue holds %d deliveries after a redelivered event, want 2", n)
	}
}

// failingStore is the in-memory store with failures switched on per method.
type failingStore struct {
	*repo.Memory
	failFindPost  error
	failFollowers error
	// failEnqueueTo fails EnqueueDelivery for this target inbox only.
	failEnqueueTo string
}

func (s *failingStore) FindLocalPostByID(ctx context.Context, id int64) (repo.LocalPost, error) {
	if s.failFindPost != nil {
		return repo.LocalPost{}, s.failFindPost
	}
	return s.Memory.FindLocalPostByID(ctx, id)
}

func (s *failingStore) RemoteFollowersOf(ctx context.Context, id int64) ([]repo.DeliveryTarget, error) {
	if s.failFollowers != nil {
		return nil, s.failFollowers
	}
	return s.Memory.RemoteFollowersOf(ctx, id)
}

func (s *failingStore) EnqueueDelivery(ctx context.Context, d repo.Delivery) error {
	if d.TargetInbox == s.failEnqueueTo {
		return errors.New("insert failed")
	}
	return s.Memory.EnqueueDelivery(ctx, d)
}

// A read that fails must not be papered over: the event has to come back.
// The lookup failure used to yield an activity with an empty actor, queued
// and acked.
func TestLookupFailureAsksForRedelivery(t *testing.T) {
	boom := errors.New("connection reset")
	cases := map[string]func(*failingStore){
		"post lookup":      func(s *failingStore) { s.failFindPost = boom },
		"followers lookup": func(s *failingStore) { s.failFollowers = boom },
	}
	for name, breakIt := range cases {
		t.Run(name, func(t *testing.T) {
			o := newOutbound(t)
			o.follow("https://small.example/users/c", "https://small.example/users/c/inbox", "")
			store := &failingStore{Memory: o.store}
			breakIt(store)

			err := o.enqueuer(store).OnPostCreated(context.Background(), postCreated("public"))

			if !errors.Is(err, boom) {
				t.Fatalf("OnPostCreated = %v, want the lookup error so the event is redelivered", err)
			}
			if n := len(o.store.Deliveries()); n != 0 {
				t.Fatalf("queued %d deliveries despite the failed lookup", n)
			}
		})
	}
}

// A failed enqueue used to be logged and the event acked, losing that
// delivery for good. It must ask for redelivery, and the redelivery must
// complete the set without duplicating what the first run did queue.
//
// The failing inbox must not hold back the others either: with a unique
// index on (activity, inbox) an inbox can exist that is never insertable,
// and stopping at it would starve every later follower of every post.
func TestEnqueueFailureAsksForRedeliveryButQueuesTheRest(t *testing.T) {
	o := newOutbound(t)
	o.follow("https://a.example/users/a", "https://a.example/users/a/inbox", "")
	o.follow("https://b.example/users/b", "https://b.example/users/b/inbox", "")
	o.follow("https://c.example/users/c", "https://c.example/users/c/inbox", "")
	o.follow("https://d.example/users/d", "https://d.example/users/d/inbox", "")
	store := &failingStore{Memory: o.store, failEnqueueTo: "https://b.example/users/b/inbox"}
	enq := o.enqueuer(store)
	evt := postCreated("public")

	err := enq.OnPostCreated(context.Background(), evt)

	if err == nil {
		t.Fatal("OnPostCreated returned nil although a delivery could not be queued")
	}
	if !strings.Contains(err.Error(), "https://b.example/users/b/inbox") {
		t.Errorf("error %q does not name the inbox that failed", err)
	}
	want := []string{
		"https://a.example/users/a/inbox",
		"https://c.example/users/c/inbox",
		"https://d.example/users/d/inbox",
	}
	if got := targetsOf(o.store.Deliveries()); !reflect.DeepEqual(got, want) {
		t.Fatalf("with one inbox failing the queue targets %v, want %v", got, want)
	}

	store.failEnqueueTo = "" // the store recovers; the event is redelivered
	if err := enq.OnPostCreated(context.Background(), evt); err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	want = []string{
		"https://a.example/users/a/inbox",
		"https://b.example/users/b/inbox",
		"https://c.example/users/c/inbox",
		"https://d.example/users/d/inbox",
	}
	if got := targetsOf(o.store.Deliveries()); !reflect.DeepEqual(got, want) {
		t.Fatalf("after redelivery the queue targets %v, want %v", got, want)
	}
}

// Inbox URLs come from remote actor documents; rows cached before they were
// vetted on fetch can hold anything. A follower whose inbox the egress
// policy refuses is skipped: queuing it could never lead to a delivery, and
// failing the event for it would be retried to no end.
func TestFollowersWithUnusableInboxesAreSkipped(t *testing.T) {
	o := newOutbound(t)
	o.follow("https://ok.example/users/a", "https://ok.example/users/a/inbox", "")
	o.follow("https://plain.example/users/b", "http://plain.example/users/b/inbox", "")
	o.follow("https://internal.example/users/c", "https://10.0.0.5/inbox", "")
	o.follow("https://meta.example/users/d", "https://169.254.169.254/latest/meta-data", "")
	o.follow("https://long.example/users/e", "https://long.example/"+strings.Repeat("a", 3000), "")
	o.follow("https://junk.example/users/f", "not a url", "")
	o.follow("https://creds.example/users/g", "https://user:pass@creds.example/inbox", "")
	// The shared inbox is the one that would be used, so it is the one judged.
	o.follow("https://shared.example/users/h", "https://shared.example/users/h/inbox", "https://localhost/inbox")
	o.follow("https://ok2.example/users/i", "https://ok2.example/users/i/inbox", "https://ok2.example/inbox")
	strict := delivery.NewEnqueuer(o.store, o.ids, egress.Policy{}, zap.NewNop())

	err := strict.OnPostCreated(context.Background(), postCreated("public"))

	if err != nil {
		t.Fatalf("OnPostCreated = %v; an unusable inbox must not fail the event", err)
	}
	want := []string{"https://ok.example/users/a/inbox", "https://ok2.example/inbox"}
	if got := targetsOf(o.store.Deliveries()); !reflect.DeepEqual(got, want) {
		t.Fatalf("queue targets %v, want %v", got, want)
	}
}

// The Enqueuer is wired to the router by event type; this pins the wiring to
// the subject post-svc publishes on.
func TestEnqueuerHandlesPostCreatedSubject(t *testing.T) {
	o := newOutbound(t)
	o.follow("https://small.example/users/c", "https://small.example/users/c/inbox", "")
	router := events.NewRouter(zap.NewNop())
	o.enqueuer(o.store).Register(router)

	evt := postCreated("public")
	data, err := json.Marshal(&evt)
	if err != nil {
		t.Fatal(err)
	}
	if got := router.Dispatch(context.Background(), events.SubjectPostCreated, data); got != events.Ack {
		t.Fatalf("Dispatch = %v, want ack", got)
	}
	if n := len(o.store.Deliveries()); n != 1 {
		t.Fatalf("queued %d deliveries, want 1", n)
	}

	// And a failing store turns into a retry, not an ack.
	store := &failingStore{Memory: o.store, failFollowers: errors.New("down")}
	router = events.NewRouter(zap.NewNop())
	o.enqueuer(store).Register(router)
	if got := router.Dispatch(context.Background(), events.SubjectPostCreated, data); got != events.Retry {
		t.Fatalf("Dispatch with a failing store = %v, want retry", got)
	}
}
