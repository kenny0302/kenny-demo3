package grpcclient_test

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	socialv1 "github.com/kenny0302/plaza/gen/plaza/social/v1"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/adapter/outbound/grpcclient"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// postSvc answers like post-svc does: ListUserPosts pages by creation time,
// newest first, and falls back to 50 posts for any limit outside 1..100.
type postSvc struct {
	postv1.PostServiceClient // the RPCs the adapter must not need
	posts                    []*postv1.Post
	err                      error
}

func newPostSvc(n int) *postSvc {
	s := &postSvc{}
	for i := 1; i <= n; i++ {
		s.posts = append(s.posts, &postv1.Post{
			Id: int64(i), ActorId: 7, CreatedAt: timestamppb.New(t0.Add(time.Duration(i) * time.Microsecond)),
		})
	}
	return s
}

func (s *postSvc) ListUserPosts(_ context.Context, req *postv1.ListUserPostsRequest, _ ...grpc.CallOption) (*postv1.ListUserPostsResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	limit := int(req.GetLimit())
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	var out []*postv1.Post
	for _, p := range s.posts {
		if p.GetActorId() != req.GetActorId() {
			continue
		}
		if req.GetBefore() != nil && !p.GetCreatedAt().AsTime().Before(req.GetBefore().AsTime()) {
			continue
		}
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetCreatedAt().AsTime().After(out[j].GetCreatedAt().AsTime()) })
	if len(out) > limit {
		out = out[:limit]
	}
	return &postv1.ListUserPostsResponse{Posts: out}, nil
}

func (s *postSvc) BatchGetPosts(_ context.Context, req *postv1.BatchGetPostsRequest, _ ...grpc.CallOption) (*postv1.BatchGetPostsResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	var out []*postv1.Post
	for _, p := range s.posts {
		for _, id := range req.GetIds() {
			if p.GetId() == id {
				out = append(out, p)
			}
		}
	}
	return &postv1.BatchGetPostsResponse{Posts: out}, nil
}

func ids(posts []*postv1.Post) []int64 {
	out := make([]int64, len(posts))
	for i, p := range posts {
		out[i] = p.GetId()
	}
	return out
}

// descending returns from, from-1, ... (n ids).
func descending(from, n int) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = int64(from - i)
	}
	return out
}

func TestRecentByActorReturnsExactlyLimitPostsWhateverPostSvcPagesAt(t *testing.T) {
	posts := grpcclient.NewPosts(newPostSvc(250))
	for _, tc := range []struct {
		limit int
		want  []int64
	}{
		{limit: 1, want: descending(250, 1)},
		{limit: 50, want: descending(250, 50)},
		{limit: 100, want: descending(250, 100)},
		{limit: 101, want: descending(250, 101)}, // one past what post-svc gives per call
		{limit: 230, want: descending(250, 230)},
		{limit: 250, want: descending(250, 250)},
		{limit: 400, want: descending(250, 250)}, // fewer than limit only when there are no more
	} {
		got, err := posts.RecentByActor(context.Background(), 7, time.Time{}, tc.limit)
		if err != nil {
			t.Fatalf("limit %d: %v", tc.limit, err)
		}
		if !reflect.DeepEqual(ids(got), tc.want) {
			t.Errorf("limit %d: got %d posts %v, want %d", tc.limit, len(got), ids(got), len(tc.want))
		}
	}
}

func TestRecentByActorHonoursBefore(t *testing.T) {
	posts := grpcclient.NewPosts(newPostSvc(250))
	before := t0.Add(201 * time.Microsecond) // the creation time of post 201: exclusive
	got, err := posts.RecentByActor(context.Background(), 7, before, 150)
	if err != nil {
		t.Fatal(err)
	}
	if want := descending(200, 150); !reflect.DeepEqual(ids(got), want) {
		t.Fatalf("got %v, want posts 200 down to 51", ids(got))
	}
}

func TestRecentByActorOfAnActorWithoutPosts(t *testing.T) {
	got, err := grpcclient.NewPosts(newPostSvc(10)).RecentByActor(context.Background(), 99, time.Time{}, 50)
	if err != nil || len(got) != 0 {
		t.Fatalf("got %v, %v; want no posts and no error", ids(got), err)
	}
}

func TestByIDs(t *testing.T) {
	svc := newPostSvc(5)
	posts := grpcclient.NewPosts(svc)

	got, err := posts.ByIDs(context.Background(), []int64{4, 99, 2})
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{2, 4}; !reflect.DeepEqual(ids(got), want) {
		t.Fatalf("got %v, want %v: unknown ids are absent", ids(got), want)
	}

	// Nothing to look up is answered without asking post-svc, even when it is down.
	svc.err = errors.New("post-svc down")
	if got, err := posts.ByIDs(context.Background(), nil); err != nil || len(got) != 0 {
		t.Fatalf("ByIDs(nil) = %v, %v; want nothing and no error", ids(got), err)
	}
}

func TestPostsReportPostSvcFailures(t *testing.T) {
	down := errors.New("post-svc down")
	posts := grpcclient.NewPosts(&postSvc{err: down})
	if _, err := posts.ByIDs(context.Background(), []int64{1}); !errors.Is(err, down) {
		t.Errorf("ByIDs error = %v, want %v", err, down)
	}
	if _, err := posts.RecentByActor(context.Background(), 7, time.Time{}, 10); !errors.Is(err, down) {
		t.Errorf("RecentByActor error = %v, want %v", err, down)
	}
}

// socialSvc answers ListFollowerIDs like social-svc: accepted local followers.
type socialSvc struct {
	socialv1.SocialServiceClient
	asked     *socialv1.ListFollowerIDsRequest
	followers []int64
	err       error
}

func (s *socialSvc) ListFollowerIDs(_ context.Context, req *socialv1.ListFollowerIDsRequest, _ ...grpc.CallOption) (*socialv1.ListFollowerIDsResponse, error) {
	s.asked = req
	if s.err != nil {
		return nil, s.err
	}
	return &socialv1.ListFollowerIDsResponse{FollowerAccountIds: s.followers}, nil
}

func TestLocalFollowerIDs(t *testing.T) {
	svc := &socialSvc{followers: []int64{3, 5}}
	got, err := grpcclient.NewFollowers(svc).LocalFollowerIDs(context.Background(), "remote", 12)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{3, 5}; !reflect.DeepEqual(got, want) {
		t.Fatalf("followers = %v, want %v", got, want)
	}
	if svc.asked.GetFolloweeKind() != "remote" || svc.asked.GetFolloweeId() != 12 || !svc.asked.GetLocalOnly() {
		t.Fatalf("asked social-svc %v, want the local followers of remote actor 12", svc.asked)
	}

	svc.err = errors.New("social-svc down")
	if _, err := grpcclient.NewFollowers(svc).LocalFollowerIDs(context.Background(), "local", 1); !errors.Is(err, svc.err) {
		t.Fatalf("error = %v, want %v", err, svc.err)
	}
}
