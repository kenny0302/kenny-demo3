package repo_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// These tests pin the queue semantics the in-memory adapter shares with the
// Postgres one (see the SQL in repo.go): the modules' own tests are only as
// meaningful as this adapter is faithful.

type clock struct{ now time.Time }

func (c *clock) Now() time.Time { return c.now }

func newQueue(t *testing.T, targets ...string) (*repo.Memory, *clock) {
	t.Helper()
	c := &clock{now: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)}
	m := repo.NewMemory()
	m.SetClock(c.Now)
	for _, target := range targets {
		err := m.EnqueueDelivery(context.Background(), repo.Delivery{
			ActivityID: "https://plaza.test/posts/1/activity", ActivityType: "Create",
			ActorURI: "https://plaza.test/users/kenny", TargetInbox: target, Body: []byte(`{}`),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return m, c
}

func claim(t *testing.T, m *repo.Memory, limit int, lease time.Duration) []repo.Delivery {
	t.Helper()
	got, err := m.ClaimDeliveries(context.Background(), limit, lease)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func settle(t *testing.T, m *repo.Memory, id int64, s repo.Settlement) {
	t.Helper()
	if err := m.SettleDelivery(context.Background(), id, s); err != nil {
		t.Fatal(err)
	}
}

func TestEnqueueIsIdempotentPerActivityAndInbox(t *testing.T) {
	m, _ := newQueue(t,
		"https://a.example/inbox",
		"https://a.example/inbox", // same activity, same inbox: no second row
		"https://b.example/inbox",
	)
	if n := len(m.Deliveries()); n != 2 {
		t.Fatalf("queue holds %d deliveries, want 2", n)
	}

	// A different activity for the same inbox is a different delivery.
	err := m.EnqueueDelivery(context.Background(), repo.Delivery{
		ActivityID: "https://plaza.test/posts/2/activity", TargetInbox: "https://a.example/inbox",
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(m.Deliveries()); n != 3 {
		t.Fatalf("queue holds %d deliveries, want 3", n)
	}
}

func TestClaimLeasesTheDelivery(t *testing.T) {
	m, c := newQueue(t, "https://a.example/inbox")
	const lease = time.Minute

	first := claim(t, m, 10, lease)
	if len(first) != 1 || first[0].Attempts != 1 {
		t.Fatalf("first claim = %+v, want the delivery on attempt 1", first)
	}

	// Until the lease runs out, nobody else gets it.
	if again := claim(t, m, 10, lease); len(again) != 0 {
		t.Fatalf("leased delivery was claimed again: %+v", again)
	}
	c.now = c.now.Add(lease - time.Second)
	if again := claim(t, m, 10, lease); len(again) != 0 {
		t.Fatalf("leased delivery was claimed again before the lease ran out: %+v", again)
	}

	// The worker died without settling: the lease returns it to the queue.
	c.now = c.now.Add(time.Second)
	again := claim(t, m, 10, lease)
	if len(again) != 1 || again[0].ID != first[0].ID || again[0].Attempts != 2 {
		t.Fatalf("claim after lease expiry = %+v, want the same delivery on attempt 2", again)
	}
}

func TestClaimTakesDueDeliveriesOldestFirstUpToLimit(t *testing.T) {
	m, c := newQueue(t, "https://a.example/inbox")
	c.now = c.now.Add(time.Second)
	for _, target := range []string{"https://b.example/inbox", "https://c.example/inbox"} {
		if err := m.EnqueueDelivery(context.Background(), repo.Delivery{
			ActivityID: "https://plaza.test/posts/1/activity", TargetInbox: target,
		}); err != nil {
			t.Fatal(err)
		}
	}

	got := claim(t, m, 2, time.Minute)
	if len(got) != 2 || got[0].TargetInbox != "https://a.example/inbox" || got[1].TargetInbox != "https://b.example/inbox" {
		t.Fatalf("claim(2) = %+v, want a then b", got)
	}
	if rest := claim(t, m, 10, time.Minute); len(rest) != 1 || rest[0].TargetInbox != "https://c.example/inbox" {
		t.Fatalf("second claim = %+v, want c", rest)
	}
}

func TestSettledRetryIsDueAfterItsDelay(t *testing.T) {
	m, c := newQueue(t, "https://a.example/inbox")
	d := claim(t, m, 1, time.Minute)[0]

	settle(t, m, d.ID, repo.Settlement{
		Status: repo.DeliveryPending, HTTPStatus: 503, Error: "HTTP 503", RetryAfter: 30 * time.Second,
	})

	// The retry delay replaces the lease, in both directions: not earlier...
	c.now = c.now.Add(29 * time.Second)
	if got := claim(t, m, 1, time.Minute); len(got) != 0 {
		t.Fatalf("claimed %+v before the retry was due", got)
	}
	// ...and not held back until the (longer) lease would have run out.
	c.now = c.now.Add(time.Second)
	if got := claim(t, m, 1, time.Minute); len(got) != 1 || got[0].Attempts != 2 {
		t.Fatalf("claim when the retry is due = %+v, want attempt 2", got)
	}
}

func TestTerminalStatusesAreFinal(t *testing.T) {
	for _, terminal := range []repo.DeliveryStatus{repo.DeliverySuccess, repo.DeliveryFailed, repo.DeliveryDropped} {
		t.Run(string(terminal), func(t *testing.T) {
			m, c := newQueue(t, "https://a.example/inbox")
			d := claim(t, m, 1, time.Minute)[0]
			settle(t, m, d.ID, repo.Settlement{Status: terminal, HTTPStatus: 200})

			// Never claimed again, however much time passes.
			c.now = c.now.Add(72 * time.Hour)
			if got := claim(t, m, 1, time.Minute); len(got) != 0 {
				t.Fatalf("%s delivery was claimed again: %+v", terminal, got)
			}
			// And a late result from an attempt that outlived its lease
			// cannot reopen it.
			settle(t, m, d.ID, repo.Settlement{Status: repo.DeliveryPending, HTTPStatus: 503, Error: "late"})
			if row := m.Deliveries()[0]; row.Status != terminal || row.HTTPStatus != 200 {
				t.Fatalf("late settlement changed a %s delivery to %s (HTTP %d)", terminal, row.Status, row.HTTPStatus)
			}
		})
	}
}

func remoteActor(uri, username, domain, keyPEM string) repo.RemoteActor {
	return repo.RemoteActor{
		ActorURI: uri, Username: username, Domain: domain,
		InboxURL: uri + "/inbox", PublicKeyID: uri + "#main-key", PublicKeyPEM: keyPEM,
	}
}

// remote_actors is UNIQUE (username, domain) besides being keyed by actor
// URI. A second actor URI claiming a taken username@domain is a conflict,
// and the row that holds the name is left as it was.
func TestUpsertRemoteActorRefusesTakenUsernameAtDomain(t *testing.T) {
	ctx := context.Background()
	m := repo.NewMemory()
	first, err := m.UpsertRemoteActor(ctx, remoteActor("https://r.example/users/1", "alice", "r.example", "key-1"))
	if err != nil {
		t.Fatal(err)
	}

	_, err = m.UpsertRemoteActor(ctx, remoteActor("https://r.example/users/2", "alice", "r.example", "key-2"))

	if !errors.Is(err, repo.ErrRemoteActorConflict) {
		t.Fatalf("second actor URI for alice@r.example: err = %v, want ErrRemoteActorConflict", err)
	}
	rows := m.RemoteActors()
	if len(rows) != 1 || rows[first.ActorURI].PublicKeyPEM != "key-1" {
		t.Fatalf("the conflict changed the stored rows: %+v", rows)
	}

	// The same username on another domain, or another username on the same
	// domain, is somebody else.
	for _, a := range []repo.RemoteActor{
		remoteActor("https://other.example/users/1", "alice", "other.example", "key-3"),
		remoteActor("https://r.example/users/3", "bob", "r.example", "key-4"),
	} {
		if _, err := m.UpsertRemoteActor(ctx, a); err != nil {
			t.Errorf("upsert %s@%s: %v", a.Username, a.Domain, err)
		}
	}
}

// Upserting a cached actor URI refreshes what the SQL's DO UPDATE lists and
// nothing else: the identity columns stay those of the first fetch.
func TestUpsertRemoteActorRefreshesOnlyTheMutableColumns(t *testing.T) {
	ctx := context.Background()
	m, c := newQueue(t)
	const uri = "https://r.example/users/1"
	first, err := m.UpsertRemoteActor(ctx, remoteActor(uri, "alice", "r.example", "key-1"))
	if err != nil {
		t.Fatal(err)
	}

	c.now = c.now.Add(time.Hour)
	renamed := remoteActor(uri, "alicia", "elsewhere.example", "key-2")
	renamed.InboxURL = uri + "/inbox2"
	renamed.SharedInbox = "https://r.example/inbox"
	renamed.DisplayName = "Alicia"
	renamed.AvatarURL = "https://r.example/a.png"
	second, err := m.UpsertRemoteActor(ctx, renamed)
	if err != nil {
		t.Fatal(err)
	}

	if second.ID != first.ID || !second.FetchedAt.Equal(c.now) {
		t.Errorf("returned id %d fetched at %v; want id %d fetched at %v", second.ID, second.FetchedAt, first.ID, c.now)
	}
	row, err := m.FindRemoteActorByURI(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	if row.Username != "alice" || row.Domain != "r.example" {
		t.Errorf("identity columns changed to %s@%s", row.Username, row.Domain)
	}
	if row.PublicKeyPEM != "key-2" || row.InboxURL != uri+"/inbox2" || row.SharedInbox != "https://r.example/inbox" ||
		row.DisplayName != "Alicia" || row.AvatarURL != "https://r.example/a.png" || !row.FetchedAt.Equal(c.now) {
		t.Errorf("mutable columns not refreshed: %+v", row)
	}
	// The name the row still holds stays taken; the name it did not take is free.
	if _, err := m.UpsertRemoteActor(ctx, remoteActor("https://r.example/users/9", "alice", "r.example", "k")); !errors.Is(err, repo.ErrRemoteActorConflict) {
		t.Errorf("alice@r.example: err = %v, want conflict", err)
	}
	if _, err := m.UpsertRemoteActor(ctx, remoteActor("https://elsewhere.example/users/9", "alicia", "elsewhere.example", "k")); err != nil {
		t.Errorf("alicia@elsewhere.example: %v", err)
	}
}
