package natsconsumer_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/timestamppb"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/adapter/inbound/natsconsumer"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/inmem"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
)

type fixture struct {
	router    *events.Router
	svc       *usecase.Service
	followers *inmem.Followers
	posts     *inmem.Posts
}

func newFixture() fixture {
	f := fixture{router: events.NewRouter(zap.NewNop()), followers: inmem.NewFollowers(), posts: inmem.NewPosts()}
	f.svc = usecase.NewService(inmem.NewStore(1000), f.followers, f.posts)
	natsconsumer.Register(f.router, f.svc)
	return f
}

// deliver hands the router an event the way JetStream would: as JSON on the
// event's subject.
func (f fixture) deliver(t *testing.T, evt events.Event) events.Disposition {
	t.Helper()
	data, err := json.Marshal(evt)
	if err != nil {
		t.Fatal(err)
	}
	return f.router.Dispatch(ctx, evt.Subject(), data)
}

func (f fixture) home(t *testing.T, accountID int64) []int64 {
	t.Helper()
	page, err := f.svc.GetHome(ctx, accountID, usecase.PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, len(page.Posts))
	for i, p := range page.Posts {
		ids[i] = p.GetId()
	}
	return ids
}

func post(id, actorID int64, at time.Time) *postv1.Post {
	return &postv1.Post{Id: id, ActorKind: "local", ActorId: actorID, Visibility: "public", CreatedAt: timestamppb.New(at)}
}

func TestSubscribesToTheEventsTheTimelineReactsTo(t *testing.T) {
	got := newFixture().router.Subjects()
	if want := []string{events.SubjectPostCreated, events.SubjectFollowed}; !reflect.DeepEqual(got, want) {
		t.Fatalf("subjects = %v, want %v", got, want)
	}
}

func TestPostCreatedReachesTheFollowersHome(t *testing.T) {
	f := newFixture()
	f.followers.Set("local", 7, 2)
	f.posts.Put(post(1, 7, t0))

	got := f.deliver(t, &events.PostCreated{Post: events.Post{
		ID: 1, ActorKind: "local", ActorID: 7, Visibility: "public", CreatedAt: t0,
	}})
	if got != events.Ack {
		t.Fatalf("disposition = %v, want ack", got)
	}
	if ids := f.home(t, 2); !reflect.DeepEqual(ids, []int64{1}) {
		t.Fatalf("home of the follower = %v, want [1]", ids)
	}
}

func TestFollowedSeedsTheFollowersHome(t *testing.T) {
	f := newFixture()
	f.posts.Put(post(1, 7, t0), post(2, 7, t0.Add(time.Second)))

	got := f.deliver(t, &events.Followed{
		FollowerKind: "local", FollowerID: 2, FolloweeKind: "local", FolloweeID: 7, State: "accepted",
	})
	if got != events.Ack {
		t.Fatalf("disposition = %v, want ack", got)
	}
	if ids := f.home(t, 2); !reflect.DeepEqual(ids, []int64{2, 1}) {
		t.Fatalf("home of the follower = %v, want [2 1]", ids)
	}
}

func TestAFailedHandlerAsksForRedelivery(t *testing.T) {
	f := newFixture()
	f.followers.Err = errors.New("social-svc down")
	got := f.deliver(t, &events.PostCreated{Post: events.Post{ID: 1, ActorKind: "local", ActorID: 7, CreatedAt: t0}})
	if got != events.Retry {
		t.Fatalf("PostCreated while social-svc is down: disposition = %v, want retry", got)
	}

	f.posts.Err = errors.New("post-svc down")
	got = f.deliver(t, &events.Followed{
		FollowerKind: "local", FollowerID: 2, FolloweeKind: "local", FolloweeID: 7, State: "accepted",
	})
	if got != events.Retry {
		t.Fatalf("Followed while post-svc is down: disposition = %v, want retry", got)
	}
}
