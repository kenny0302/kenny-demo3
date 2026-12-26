package grpcsvc_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	timelinev1 "github.com/kenny0302/plaza/gen/plaza/timeline/v1"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/adapter/inbound/grpcsvc"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/inmem"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func second(n int64) *timestamppb.Timestamp {
	return timestamppb.New(t0.Add(time.Duration(n) * time.Second))
}

type fixture struct {
	srv   *grpcsvc.Server
	store *inmem.Store
	posts *inmem.Posts
}

// newFixture serves a timeline in which local actor 7 has n public posts,
// post i created at second i.
func newFixture(t *testing.T, n int64) fixture {
	t.Helper()
	f := fixture{store: inmem.NewStore(1000), posts: inmem.NewPosts()}
	svc := usecase.NewService(f.store, inmem.NewFollowers(), f.posts)
	for id := int64(1); id <= n; id++ {
		f.posts.Put(&postv1.Post{Id: id, ActorKind: "local", ActorId: 7, Visibility: "public", CreatedAt: second(id)})
		err := svc.OnPostCreated(context.Background(), events.PostCreated{Post: events.Post{
			ID: id, ActorKind: "local", ActorID: 7, Visibility: "public", CreatedAt: second(id).AsTime(),
		}})
		if err != nil {
			t.Fatalf("OnPostCreated: %v", err)
		}
	}
	f.srv = grpcsvc.New(svc)
	return f
}

// response is what the three response messages have in common.
type response interface {
	GetPosts() []*postv1.Post
	GetHasMore() bool
	GetNextCursor() *timestamppb.Timestamp
}

// rpcs calls each of the three RPCs for actor/account 7 with the same paging.
func (f fixture) rpcs() map[string]func(ctx context.Context, limit int64, before *timestamppb.Timestamp) (response, error) {
	return map[string]func(context.Context, int64, *timestamppb.Timestamp) (response, error){
		"GetHome": func(ctx context.Context, limit int64, before *timestamppb.Timestamp) (response, error) {
			return f.srv.GetHome(ctx, &timelinev1.GetHomeRequest{AccountId: 7, Limit: limit, Before: before})
		},
		"GetUser": func(ctx context.Context, limit int64, before *timestamppb.Timestamp) (response, error) {
			return f.srv.GetUser(ctx, &timelinev1.GetUserRequest{AccountId: 7, Limit: limit, Before: before})
		},
		"GetPublic": func(ctx context.Context, limit int64, before *timestamppb.Timestamp) (response, error) {
			return f.srv.GetPublic(ctx, &timelinev1.GetPublicRequest{Limit: limit, Before: before})
		},
	}
}

func ids(r response) []int64 {
	out := make([]int64, len(r.GetPosts()))
	for i, p := range r.GetPosts() {
		out[i] = p.GetId()
	}
	return out
}

func TestEveryRPCPagesTheSameWay(t *testing.T) {
	f := newFixture(t, 5)
	for name, call := range f.rpcs() {
		t.Run(name, func(t *testing.T) {
			first, err := call(context.Background(), 2, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(ids(first), []int64{5, 4}) || !first.GetHasMore() {
				t.Fatalf("page 1 = %v more=%v, want [5 4] and more", ids(first), first.GetHasMore())
			}
			if got := first.GetNextCursor(); got == nil || !got.AsTime().Equal(second(4).AsTime()) {
				t.Fatalf("page 1 next_cursor = %v, want the creation time of post 4", got)
			}

			next, err := call(context.Background(), 2, first.GetNextCursor())
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(ids(next), []int64{3, 2}) || !next.GetHasMore() {
				t.Fatalf("page 2 = %v more=%v, want [3 2] and more", ids(next), next.GetHasMore())
			}

			last, err := call(context.Background(), 2, next.GetNextCursor())
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(ids(last), []int64{1}) || last.GetHasMore() || last.GetNextCursor() != nil {
				t.Fatalf("page 3 = %v more=%v next_cursor=%v, want [1], no more and no cursor",
					ids(last), last.GetHasMore(), last.GetNextCursor())
			}
		})
	}
}

func TestEveryRPCLeavesLimitsToTheUseCase(t *testing.T) {
	f := newFixture(t, 120)
	for name, call := range f.rpcs() {
		for _, tc := range []struct {
			limit int64
			want  int
		}{{0, 50}, {-3, 50}, {7, 7}, {100, 100}, {1000, 100}} {
			resp, err := call(context.Background(), tc.limit, nil)
			if err != nil {
				t.Fatalf("%s limit %d: %v", name, tc.limit, err)
			}
			if len(resp.GetPosts()) != tc.want {
				t.Errorf("%s limit %d: %d posts, want %d", name, tc.limit, len(resp.GetPosts()), tc.want)
			}
		}
	}
}

func TestMissingAccountIsAnInvalidArgument(t *testing.T) {
	f := newFixture(t, 1)
	_, err := f.srv.GetHome(context.Background(), &timelinev1.GetHomeRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetHome without account_id: %v, want InvalidArgument", err)
	}
	_, err = f.srv.GetUser(context.Background(), &timelinev1.GetUserRequest{AccountId: -1})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetUser with a negative account_id: %v, want InvalidArgument", err)
	}
	// Invalid stays invalid even while a dependency is down or the caller is gone.
	f.store.Err = errors.New("redis down")
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = f.srv.GetHome(cancelled, &timelinev1.GetHomeRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetHome without account_id during an outage: %v, want InvalidArgument", err)
	}
}

func TestOutagesAreUnavailableNotInternal(t *testing.T) {
	for name, breakIt := range map[string]func(fixture){
		"store down":    func(f fixture) { f.store.Err = errors.New("redis down") },
		"post-svc down": func(f fixture) { f.posts.Err = errors.New("post-svc down") },
	} {
		f := newFixture(t, 3)
		breakIt(f)
		for rpc, call := range f.rpcs() {
			if _, err := call(context.Background(), 2, nil); status.Code(err) != codes.Unavailable {
				t.Errorf("%s, %s: %v, want Unavailable", name, rpc, err)
			}
		}
	}
}

func TestACallerThatGaveUpIsNotReportedAsAnOutage(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancel2 := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel2()

	for _, tc := range []struct {
		name string
		ctx  context.Context
		want codes.Code
	}{
		{"cancelled", cancelled, codes.Canceled},
		{"deadline exceeded", expired, codes.DeadlineExceeded},
	} {
		f := newFixture(t, 3)
		f.store.Err = tc.ctx.Err() // what a real store returns once its context is done
		for rpc, call := range f.rpcs() {
			if _, err := call(tc.ctx, 2, nil); status.Code(err) != tc.want {
				t.Errorf("%s, %s: %v, want %v", tc.name, rpc, err, tc.want)
			}
		}
	}
}
