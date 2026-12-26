// Package grpcclient holds the gRPC adapters of usecase.Followers and
// usecase.Posts: they ask social-svc and post-svc. The use case sees three
// narrow questions; the request shapes and quirks of the two services stay in
// here.
package grpcclient

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	socialv1 "github.com/kenny0302/plaza/gen/plaza/social/v1"
)

// Followers asks social-svc who follows an actor.
type Followers struct {
	social socialv1.SocialServiceClient
}

func NewFollowers(social socialv1.SocialServiceClient) *Followers {
	return &Followers{social: social}
}

func (f *Followers) LocalFollowerIDs(ctx context.Context, actorKind string, actorID int64) ([]int64, error) {
	resp, err := f.social.ListFollowerIDs(ctx, &socialv1.ListFollowerIDsRequest{
		FolloweeKind: actorKind,
		FolloweeId:   actorID,
		LocalOnly:    true,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetFollowerAccountIds(), nil
}

// Posts asks post-svc for posts.
type Posts struct {
	posts postv1.PostServiceClient
}

func NewPosts(posts postv1.PostServiceClient) *Posts {
	return &Posts{posts: posts}
}

func (p *Posts) ByIDs(ctx context.Context, ids []int64) ([]*postv1.Post, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	resp, err := p.posts.BatchGetPosts(ctx, &postv1.BatchGetPostsRequest{Ids: ids})
	if err != nil {
		return nil, err
	}
	return resp.GetPosts(), nil
}

// listPageMax is the most posts post-svc returns per ListUserPosts call. It
// does not clamp a larger limit: it answers with its default page of 50, so
// asking for more in one call would silently return fewer.
const listPageMax = 100

// RecentByActor fetches as many pages from post-svc as limit takes.
func (p *Posts) RecentByActor(ctx context.Context, actorID int64, before time.Time, limit int) ([]*postv1.Post, error) {
	var out []*postv1.Post
	for len(out) < limit {
		want := min(limit-len(out), listPageMax)
		req := &postv1.ListUserPostsRequest{ActorId: actorID, Limit: int64(want)}
		if !before.IsZero() {
			req.Before = timestamppb.New(before)
		}
		resp, err := p.posts.ListUserPosts(ctx, req)
		if err != nil {
			return nil, err
		}
		page := resp.GetPosts()
		if len(page) > want {
			page = page[:want]
		}
		out = append(out, page...)
		if len(page) < want {
			break
		}
		// post-svc pages by creation time, exclusive, at the microsecond its
		// database keeps: the next call starts right after this one. Two
		// posts of one actor in the same microsecond, on either side of a
		// call's end, would lose the second; post-svc offers no way around it.
		before = page[len(page)-1].GetCreatedAt().AsTime()
	}
	return out, nil
}
