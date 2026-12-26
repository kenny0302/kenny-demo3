package usecase_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/inmem"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
)

// second returns a creation time n seconds into the test's timeline.
func second(n int64) time.Time { return t0.Add(time.Duration(n) * time.Second) }

// world is the timeline use case on in-memory adapters.
type world struct {
	t         *testing.T
	store     *inmem.Store
	followers *inmem.Followers
	posts     *inmem.Posts
	svc       *usecase.Service
}

func newWorld(t *testing.T) *world {
	w := &world{t: t, store: inmem.NewStore(1000), followers: inmem.NewFollowers(), posts: inmem.NewPosts()}
	w.svc = usecase.NewService(w.store, w.followers, w.posts)
	return w
}

// write makes a post exist in post-svc without telling the timeline about it.
func (w *world) write(id int64, actorKind string, actorID int64, visibility string, at time.Time) events.PostCreated {
	w.posts.Put(&postv1.Post{
		Id: id, ActorKind: actorKind, ActorId: actorID, Visibility: visibility, CreatedAt: timestamppb.New(at),
	})
	return events.PostCreated{Post: events.Post{
		ID: id, ActorKind: actorKind, ActorID: actorID, Visibility: visibility, CreatedAt: at,
	}}
}

// publish writes a post and delivers its PostCreated event.
func (w *world) publish(id int64, actorKind string, actorID int64, visibility string, at time.Time) {
	w.t.Helper()
	if err := w.svc.OnPostCreated(ctx, w.write(id, actorKind, actorID, visibility, at)); err != nil {
		w.t.Fatalf("OnPostCreated(post %d): %v", id, err)
	}
}

// stored returns the post ids the store holds for tl, newest first.
func (w *world) stored(tl usecase.Timeline) []int64 {
	w.t.Helper()
	entries, err := w.store.Range(ctx, tl, usecase.Newest, 10000)
	if err != nil {
		w.t.Fatalf("Range(%v): %v", tl, err)
	}
	ids := make([]int64, len(entries))
	for i, e := range entries {
		ids[i] = e.PostID
	}
	return ids
}

type reader func(usecase.PageRequest) (usecase.Page, error)

func (w *world) home(accountID int64) reader {
	return func(r usecase.PageRequest) (usecase.Page, error) { return w.svc.GetHome(ctx, accountID, r) }
}

func (w *world) user(actorID int64) reader {
	return func(r usecase.PageRequest) (usecase.Page, error) { return w.svc.GetUser(ctx, actorID, r) }
}

func (w *world) public() reader {
	return func(r usecase.PageRequest) (usecase.Page, error) { return w.svc.GetPublic(ctx, r) }
}

func idsOf(p usecase.Page) []int64 {
	ids := make([]int64, len(p.Posts))
	for i, post := range p.Posts {
		ids[i] = post.GetId()
	}
	return ids
}

func mustRead(t *testing.T, read reader, req usecase.PageRequest) usecase.Page {
	t.Helper()
	p, err := read(req)
	if err != nil {
		t.Fatalf("read %+v: %v", req, err)
	}
	return p
}

// walk follows NextCursor from the first page to the last, the way a client
// does, and returns the post ids of each page. It fails the test when a page
// breaks what Page promises.
func walk(t *testing.T, read reader, limit int64) [][]int64 {
	t.Helper()
	var pages [][]int64
	req := usecase.PageRequest{Limit: limit}
	for range 1000 {
		p := mustRead(t, read, req)
		pages = append(pages, idsOf(p))
		if !p.HasMore {
			if !p.NextCursor.IsZero() {
				t.Fatalf("last page carries a cursor: %v", p.NextCursor)
			}
			return pages
		}
		if len(p.Posts) == 0 {
			t.Fatalf("page %d is empty yet says there is more", len(pages))
		}
		if p.NextCursor.IsZero() || (!req.Before.IsZero() && !p.NextCursor.Before(req.Before)) {
			t.Fatalf("page %d: cursor %v does not move on from %v", len(pages), p.NextCursor, req.Before)
		}
		req.Before = p.NextCursor
	}
	t.Fatal("paging does not end")
	return nil
}

func flatten(pages [][]int64) []int64 {
	var out []int64
	for _, p := range pages {
		out = append(out, p...)
	}
	return out
}

// descending returns from, from-1, ..., to.
func descending(from, to int64) []int64 {
	var out []int64
	for id := from; id >= to; id-- {
		out = append(out, id)
	}
	return out
}

func wantIDs(t *testing.T, what string, got []int64, want ...int64) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

// ---- reacting to PostCreated ----

// The fan-out matrix of the package comment, cell by cell.
func TestOnPostCreatedFanOut(t *testing.T) {
	const author, followerA, followerB, bystander = 1, 2, 3, 9
	for _, tc := range []struct {
		actorKind  string
		visibility string
		// Where the post must be, besides the homes of the author's followers.
		user, public, authorHome bool
	}{
		{"local", "public", true, true, true},
		{"local", "unlisted", true, false, true},
		{"local", "followers", true, false, true},
		{"remote", "public", false, false, false},
		{"remote", "unlisted", false, false, false},
		{"remote", "followers", false, false, false},
	} {
		for _, followers := range [][]int64{nil, {followerA, followerB}} {
			t.Run(fmt.Sprintf("%s author, %s, %d followers", tc.actorKind, tc.visibility, len(followers)), func(t *testing.T) {
				w := newWorld(t)
				w.followers.Set(tc.actorKind, author, followers...)
				// The same id as a follower of the other kind of actor must not matter.
				w.followers.Set(otherKind(tc.actorKind), author, bystander)

				w.publish(100, tc.actorKind, author, tc.visibility, second(1))

				present := func(in bool) []int64 {
					if in {
						return []int64{100}
					}
					return nil
				}
				wantIDs(t, "user timeline of the author", w.stored(usecase.User(author)), present(tc.user)...)
				wantIDs(t, "public timeline", w.stored(usecase.Public()), present(tc.public)...)
				wantIDs(t, "home of the author", w.stored(usecase.Home(author)), present(tc.authorHome)...)
				for _, f := range []int64{followerA, followerB} {
					wantIDs(t, fmt.Sprintf("home of account %d", f), w.stored(usecase.Home(f)), present(len(followers) > 0)...)
				}
				wantIDs(t, "home of a bystander", w.stored(usecase.Home(bystander)))
				wantIDs(t, "user timeline of a follower", w.stored(usecase.User(followerA)))
			})
		}
	}
}

func otherKind(kind string) string {
	if kind == "local" {
		return "remote"
	}
	return "local"
}

// Defect: an author nobody follows never saw their own posts in home.
func TestAuthorWithoutFollowersReadsOwnPostsInHome(t *testing.T) {
	w := newWorld(t)
	w.publish(1, "local", 7, "public", second(1))
	w.publish(2, "local", 7, "followers", second(2))

	wantIDs(t, "home of the author", idsOf(mustRead(t, w.home(7), usecase.PageRequest{})), 2, 1)
}

func TestFollowersReadThePostInHomeAndEveryoneReadsPublicPosts(t *testing.T) {
	w := newWorld(t)
	w.followers.Set("local", 7, 2)
	w.followers.Set("remote", 30, 2)
	w.publish(1, "local", 7, "public", second(1))
	w.publish(2, "local", 7, "followers", second(2))
	w.publish(3, "remote", 30, "public", second(3))

	wantIDs(t, "home of the follower", idsOf(mustRead(t, w.home(2), usecase.PageRequest{})), 3, 2, 1)
	wantIDs(t, "home of the author", idsOf(mustRead(t, w.home(7), usecase.PageRequest{})), 2, 1)
	wantIDs(t, "public timeline", idsOf(mustRead(t, w.public(), usecase.PageRequest{})), 1)
}

// The user timeline is read without saying who is asking, so it holds only
// what anyone may read, wherever the posts come from: the cache or post-svc.
func TestUserTimelineShowsPublicAndUnlistedPostsOnly(t *testing.T) {
	for name, cached := range map[string]bool{"from the cache": true, "from post-svc": false} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			for i, visibility := range []string{"public", "followers", "unlisted", "followers", "direct", "public"} {
				id := int64(i + 1)
				if cached {
					w.publish(id, "local", 7, visibility, second(id))
				} else {
					w.write(id, "local", 7, visibility, second(id))
				}
			}

			wantIDs(t, "first page", idsOf(mustRead(t, w.user(7), usecase.PageRequest{})), 6, 3, 1)
			// walk also fails on an empty page that says there is more.
			wantIDs(t, "all pages", flatten(walk(t, w.user(7), 1)), 6, 3, 1)
			if cached {
				wantIDs(t, "home of the author", idsOf(mustRead(t, w.home(7), usecase.PageRequest{})), descending(6, 1)...)
			}
		})
	}
}

func TestPostCreatedDeliveredTwiceAddsThePostOnce(t *testing.T) {
	w := newWorld(t)
	w.followers.Set("local", 7, 2)
	w.publish(1, "local", 7, "public", second(1))
	w.publish(1, "local", 7, "public", second(1))

	for _, tl := range []usecase.Timeline{usecase.Home(7), usecase.Home(2), usecase.User(7), usecase.Public()} {
		wantIDs(t, tl.String(), w.stored(tl), 1)
	}
}

// When social-svc is down the event fails, to be delivered again, but what
// does not depend on social-svc is already done.
func TestAuthorTimelinesDoNotWaitForSocialSvc(t *testing.T) {
	w := newWorld(t)
	w.followers.Set("local", 7, 2)
	w.followers.Err = errors.New("social-svc down")

	err := w.svc.OnPostCreated(ctx, w.write(1, "local", 7, "public", second(1)))
	if !errors.Is(err, usecase.ErrUnavailable) || !errors.Is(err, w.followers.Err) {
		t.Fatalf("OnPostCreated error = %v, want ErrUnavailable carrying the cause", err)
	}
	wantIDs(t, "home of the author", w.stored(usecase.Home(7)), 1)
	wantIDs(t, "public timeline", w.stored(usecase.Public()), 1)
	wantIDs(t, "home of the follower", w.stored(usecase.Home(2)))

	// Redelivery once social-svc is back completes the fan-out.
	w.followers.Err = nil
	w.publish(1, "local", 7, "public", second(1))
	wantIDs(t, "home of the follower", w.stored(usecase.Home(2)), 1)
	wantIDs(t, "home of the author", w.stored(usecase.Home(7)), 1)
}

func TestOnPostCreatedReportsAStoreOutage(t *testing.T) {
	w := newWorld(t)
	w.store.Err = errors.New("redis down")
	for _, kind := range []string{"local", "remote"} {
		w.followers.Set(kind, 7, 2)
		err := w.svc.OnPostCreated(ctx, w.write(1, kind, 7, "public", second(1)))
		if !errors.Is(err, usecase.ErrUnavailable) || !errors.Is(err, w.store.Err) {
			t.Fatalf("%s author: error = %v, want ErrUnavailable carrying the cause", kind, err)
		}
	}
}

// ---- reacting to Followed ----

func TestAcceptedLocalFollowSeedsHomeWithTheFolloweesLatestPosts(t *testing.T) {
	w := newWorld(t)
	for id := int64(1); id <= 60; id++ {
		w.write(id, "local", 7, "public", second(id))
	}
	w.write(900, "local", 8, "public", second(900)) // somebody else's post

	err := w.svc.OnFollowed(ctx, events.Followed{
		FollowerKind: "local", FollowerID: 2, FolloweeKind: "local", FolloweeID: 7, State: "accepted",
	})
	if err != nil {
		t.Fatalf("OnFollowed: %v", err)
	}
	// The newest 50 of the followee's 60 posts, and nothing else.
	wantIDs(t, "home of the follower", flatten(walk(t, w.home(2), 100)), descending(60, 11)...)
	wantIDs(t, "home of the followee", w.stored(usecase.Home(7)))
}

func TestFollowsThatDoNotSeed(t *testing.T) {
	for name, e := range map[string]events.Followed{
		"pending":         {FollowerKind: "local", FollowerID: 2, FolloweeKind: "local", FolloweeID: 7, State: "pending"},
		"remote followee": {FollowerKind: "local", FollowerID: 2, FolloweeKind: "remote", FolloweeID: 7, State: "accepted"},
		"remote follower": {FollowerKind: "remote", FollowerID: 2, FolloweeKind: "local", FolloweeID: 7, State: "accepted"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.write(1, "local", 7, "public", second(1))
			// Asking post-svc would fail: these follows must not even ask.
			w.posts.Err = errors.New("post-svc down")
			if err := w.svc.OnFollowed(ctx, e); err != nil {
				t.Fatalf("OnFollowed: %v", err)
			}
			wantIDs(t, "home of the follower", w.stored(usecase.Home(2)))
		})
	}
}

func TestOnFollowedReportsOutages(t *testing.T) {
	accepted := events.Followed{FollowerKind: "local", FollowerID: 2, FolloweeKind: "local", FolloweeID: 7, State: "accepted"}

	w := newWorld(t)
	w.write(1, "local", 7, "public", second(1))
	w.posts.Err = errors.New("post-svc down")
	if err := w.svc.OnFollowed(ctx, accepted); !errors.Is(err, usecase.ErrUnavailable) {
		t.Fatalf("post-svc down: error = %v, want ErrUnavailable", err)
	}

	w = newWorld(t)
	w.write(1, "local", 7, "public", second(1))
	w.store.Err = errors.New("redis down")
	if err := w.svc.OnFollowed(ctx, accepted); !errors.Is(err, usecase.ErrUnavailable) {
		t.Fatalf("store down: error = %v, want ErrUnavailable", err)
	}
}

// ---- reading pages ----

func TestPagesChainNewestFirstWithoutLossOrRepeat(t *testing.T) {
	w := newWorld(t)
	w.followers.Set("local", 7, 2)
	for id := int64(1); id <= 23; id++ {
		w.publish(id, "local", 7, "public", second(id))
	}
	for name, read := range map[string]reader{
		"home of the author": w.home(7), "home of a follower": w.home(2), "posts of the author": w.user(7), "public": w.public(),
	} {
		t.Run(name, func(t *testing.T) {
			pages := walk(t, read, 5)
			wantIDs(t, "all pages", flatten(pages), descending(23, 1)...)
			if len(pages) != 5 || len(pages[0]) != 5 || len(pages[4]) != 3 {
				t.Fatalf("pages = %v, want four pages of 5 and one of 3", pages)
			}
		})
	}
}

func TestFirstPageSaysWhetherThereIsMore(t *testing.T) {
	w := newWorld(t)
	for id := int64(1); id <= 3; id++ {
		w.publish(id, "local", 7, "public", second(id))
	}
	exact := mustRead(t, w.public(), usecase.PageRequest{Limit: 3})
	if exact.HasMore || !exact.NextCursor.IsZero() || len(exact.Posts) != 3 {
		t.Fatalf("page of exactly the whole timeline = %+v, want 3 posts and no more", exact)
	}
	short := mustRead(t, w.public(), usecase.PageRequest{Limit: 2})
	if !short.HasMore || !short.NextCursor.Equal(second(2)) {
		t.Fatalf("page = %v more=%v cursor=%v, want more and the cursor of post 2", idsOf(short), short.HasMore, short.NextCursor)
	}
	empty := mustRead(t, w.home(99), usecase.PageRequest{})
	if empty.HasMore || len(empty.Posts) != 0 {
		t.Fatalf("page of an empty timeline = %+v", empty)
	}
}

func TestLimitDefaultAndCap(t *testing.T) {
	w := newWorld(t)
	for id := int64(1); id <= 120; id++ {
		w.publish(id, "local", 7, "public", second(id))
	}
	for _, tc := range []struct {
		limit int64
		want  int
	}{
		{limit: 0, want: usecase.DefaultPageSize},
		{limit: -5, want: usecase.DefaultPageSize},
		{limit: 1, want: 1},
		{limit: 100, want: 100},
		{limit: 101, want: usecase.MaxPageSize},
		{limit: 1 << 40, want: usecase.MaxPageSize},
	} {
		for name, read := range map[string]reader{"home": w.home(7), "user": w.user(7), "public": w.public()} {
			p := mustRead(t, read, usecase.PageRequest{Limit: tc.limit})
			if len(p.Posts) != tc.want || !p.HasMore {
				t.Errorf("%s, limit %d: %d posts (more=%v), want %d and more", name, tc.limit, len(p.Posts), p.HasMore, tc.want)
			}
		}
	}
	if usecase.DefaultPageSize != 50 || usecase.MaxPageSize != 100 {
		t.Errorf("page sizes are %d by default and %d at most; api-gateway expects 50 and 100", usecase.DefaultPageSize, usecase.MaxPageSize)
	}
}

func TestBeforeIsExclusiveAndReadAtTheMillisecond(t *testing.T) {
	w := newWorld(t)
	for id := int64(1); id <= 5; id++ {
		w.publish(id, "local", 7, "public", second(id).Add(250*time.Microsecond))
	}
	for name, read := range map[string]reader{"home": w.home(7), "user": w.user(7), "public": w.public()} {
		// Post 3 was created at second 3 plus 250µs. Any Before within that
		// millisecond leaves it out, and a Before just past it takes it in.
		for _, before := range []time.Duration{0, 250 * time.Microsecond, 900 * time.Microsecond} {
			p := mustRead(t, read, usecase.PageRequest{Before: second(3).Add(before)})
			wantIDs(t, fmt.Sprintf("%s before second 3 + %v", name, before), idsOf(p), 2, 1)
		}
		p := mustRead(t, read, usecase.PageRequest{Before: second(3).Add(time.Millisecond)})
		wantIDs(t, name+" before second 3 + 1ms", idsOf(p), 3, 2, 1)
	}
}

func TestPostsComeBackHydratedInTimelineOrder(t *testing.T) {
	w := newWorld(t)
	// Ids run against time, so post-svc's id order is the wrong order.
	w.publish(30, "local", 7, "public", second(1))
	w.publish(20, "local", 7, "public", second(2))
	w.publish(10, "local", 7, "public", second(3))

	p := mustRead(t, w.public(), usecase.PageRequest{})
	wantIDs(t, "public timeline", idsOf(p), 10, 20, 30)
	if got := p.Posts[0]; got.GetActorId() != 7 || got.GetVisibility() != "public" || !got.GetCreatedAt().AsTime().Equal(second(3)) {
		t.Fatalf("post 10 came back as %v, want post-svc's copy", got)
	}
}

// ---- the user timeline is a cache of post-svc ----

// Defect: with nothing cached the read ignored Before and reported neither
// HasMore nor NextCursor, so every page was the newest page.
func TestGetUserWithNothingCachedPagesThroughPostSvc(t *testing.T) {
	w := newWorld(t)
	for id := int64(1); id <= 7; id++ {
		w.write(id, "local", 7, "public", second(id))
	}
	wantIDs(t, "user timeline in the store", w.stored(usecase.User(7)))

	first := mustRead(t, w.user(7), usecase.PageRequest{Limit: 3})
	wantIDs(t, "page 1", idsOf(first), 7, 6, 5)
	if !first.HasMore || !first.NextCursor.Equal(second(5)) {
		t.Fatalf("page 1: more=%v cursor=%v, want more and the cursor of post 5", first.HasMore, first.NextCursor)
	}
	next := mustRead(t, w.user(7), usecase.PageRequest{Limit: 3, Before: first.NextCursor})
	wantIDs(t, "page 2", idsOf(next), 4, 3, 2)

	pages := walk(t, w.user(7), 3)
	if want := [][]int64{{7, 6, 5}, {4, 3, 2}, {1}}; !reflect.DeepEqual(pages, want) {
		t.Fatalf("pages = %v, want %v", pages, want)
	}
}

// Defect: a client that paged past the cached posts was sent back to the
// newest page.
func TestGetUserPagesPastTheCachedPosts(t *testing.T) {
	w := newWorld(t)
	for id := int64(1); id <= 25; id++ {
		w.write(id, "local", 7, "public", second(id)) // written before the cache existed
	}
	for id := int64(26); id <= 30; id++ {
		w.publish(id, "local", 7, "public", second(id)) // cached
	}
	wantIDs(t, "user timeline in the store", w.stored(usecase.User(7)), 30, 29, 28, 27, 26)

	for _, limit := range []int64{2, 4, 5, 7, 50} {
		pages := walk(t, w.user(7), limit)
		wantIDs(t, fmt.Sprintf("all pages at limit %d", limit), flatten(pages), descending(30, 1)...)
		for i, p := range pages[:len(pages)-1] {
			if int64(len(p)) != limit {
				t.Fatalf("limit %d: page %d has %d posts", limit, i+1, len(p))
			}
		}
	}
}

func TestGetUserPagesPastTheCacheCap(t *testing.T) {
	w := newWorld(t)
	const total = usecase.UserCap + 30
	for id := int64(1); id <= total; id++ {
		w.publish(id, "local", 7, "public", second(id))
	}
	if cached := w.stored(usecase.User(7)); len(cached) != usecase.UserCap {
		t.Fatalf("store keeps %d posts of the actor, want %d", len(cached), usecase.UserCap)
	}
	wantIDs(t, "all pages", flatten(walk(t, w.user(7), 50)), descending(total, 1)...)
}

func TestGetUserFromPostSvcLeavesOtherActorsAndDeletedPostsOut(t *testing.T) {
	w := newWorld(t)
	w.write(1, "local", 7, "public", second(1))
	w.write(2, "local", 8, "public", second(2))
	w.write(3, "local", 7, "public", second(3))
	w.write(4, "local", 7, "public", second(4))
	w.posts.Delete(3)

	wantIDs(t, "posts of actor 7", flatten(walk(t, w.user(7), 1)), 4, 1)
}

// ---- deleted posts ----

func sixPostsInHome(t *testing.T) *world {
	w := newWorld(t)
	for id := int64(1); id <= 6; id++ {
		w.publish(id, "local", 7, "public", second(id))
	}
	return w
}

// Risk: the cursor used to be the creation time of the last post that still
// existed, so a deleted post at the end of a page made the next page repeat.
func TestCursorComesFromTheEntriesReadNotFromThePostsStillThere(t *testing.T) {
	w := sixPostsInHome(t)
	w.posts.Delete(5) // the last entry of the first page of two

	first := mustRead(t, w.home(7), usecase.PageRequest{Limit: 2})
	wantIDs(t, "page 1", idsOf(first), 6)
	if !first.HasMore || !first.NextCursor.Equal(second(5)) {
		t.Fatalf("page 1: more=%v cursor=%v, want more and the cursor of the deleted post 5", first.HasMore, first.NextCursor)
	}
	wantIDs(t, "all pages", flatten(walk(t, w.home(7), 2)), 6, 4, 3, 2, 1)
}

// Risk: a page whose posts were all deleted came back empty and without a
// cursor, hiding every older post.
func TestOlderPostsStayReachableBehindAPageOfDeletedPosts(t *testing.T) {
	for name, deleted := range map[string][]int64{
		"the first page":  {6, 5},
		"a middle page":   {4, 3},
		"two pages":       {6, 5, 4, 3},
		"part of a page":  {5, 4},
		"all but the end": {6, 5, 4, 3, 2},
	} {
		t.Run(name, func(t *testing.T) {
			w := sixPostsInHome(t)
			w.posts.Delete(deleted...)
			want := []int64{}
			for _, id := range descending(6, 1) {
				if !contains(deleted, id) {
					want = append(want, id)
				}
			}
			// walk also fails on an empty page that says there is more.
			wantIDs(t, "all pages", flatten(walk(t, w.home(7), 2)), want...)
		})
	}
}

// countingStore counts the reads that reach the store.
type countingStore struct {
	usecase.Store
	ranges int
}

func (c *countingStore) Range(ctx context.Context, tl usecase.Timeline, before usecase.Cursor, n int) ([]usecase.Entry, error) {
	c.ranges++
	return c.Store.Range(ctx, tl, before, n)
}

// Nothing removes a deleted post from the timelines it is in, so a reader can
// meet any number of them in a row. Getting past them must not cost one
// round-trip to Redis and one to post-svc per page of the size asked for.
func TestALongStretchOfDeletedPostsCostsFewReads(t *testing.T) {
	const n = 900
	for _, limit := range []int64{1, 20, 100} {
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			w := newWorld(t)
			store := &countingStore{Store: w.store}
			w.svc = usecase.NewService(store, w.followers, w.posts)
			var dead []int64
			for id := int64(1); id <= n; id++ {
				w.publish(id, "local", 7, "public", second(id))
				if id > 3 {
					dead = append(dead, id)
				}
			}
			w.posts.Delete(dead...)
			store.ranges = 0

			p := mustRead(t, w.home(7), usecase.PageRequest{Limit: limit})

			want := []int64{3, 2, 1}
			if limit < 3 {
				want = want[:limit]
			}
			wantIDs(t, "page behind the deleted posts", idsOf(p), want...)
			if p.HasMore != (limit < 3) {
				t.Errorf("HasMore = %v with %d posts left and limit %d", p.HasMore, 3, limit)
			}
			if store.ranges > 15 {
				t.Errorf("the page took %d reads of the store to get past %d deleted posts, want at most 15", store.ranges, len(dead))
			}
			wantIDs(t, "all pages", flatten(walk(t, w.home(7), limit)), 3, 2, 1)
		})
	}
}

func TestTimelineOfOnlyDeletedPostsReadsAsEmptyAndEnded(t *testing.T) {
	w := sixPostsInHome(t)
	w.posts.Delete(1, 2, 3, 4, 5, 6)

	p := mustRead(t, w.home(7), usecase.PageRequest{Limit: 2})
	if len(p.Posts) != 0 || p.HasMore || !p.NextCursor.IsZero() {
		t.Fatalf("page = %+v, want an empty last page", p)
	}
}

func contains(ids []int64, id int64) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// ---- posts created in the same millisecond ----

// Risk: the cursor is a millisecond and exclusive, so of two posts created in
// one millisecond on either side of a page end, the second was never served.
func TestPostsOfOneMillisecondAreNotSplitAcrossPages(t *testing.T) {
	w := newWorld(t)
	w.followers.Set("local", 7, 2)
	w.publish(4, "local", 7, "public", second(3))
	w.publish(3, "local", 7, "public", second(2).Add(900*time.Microsecond)) // same millisecond
	w.publish(2, "local", 7, "public", second(2).Add(100*time.Microsecond)) // as this one
	w.publish(1, "local", 7, "public", second(1))

	for name, read := range map[string]reader{
		"home of the author": w.home(7), "home of a follower": w.home(2), "posts of the author": w.user(7), "public": w.public(),
	} {
		t.Run(name, func(t *testing.T) {
			// At limit 2 the page end would fall between posts 3 and 2.
			pages := walk(t, read, 2)
			if len(pages) != 3 || !reflect.DeepEqual(pages[0], []int64{4}) || !sameSet(pages[1], 3, 2) || !reflect.DeepEqual(pages[2], []int64{1}) {
				t.Fatalf("pages = %v, want [4] then posts 3 and 2 together then [1]", pages)
			}
		})
	}
}

func TestSameMillisecondPostsFromPostSvcAreNotSplitEither(t *testing.T) {
	w := newWorld(t) // nothing cached: the read is answered by post-svc
	w.write(4, "local", 7, "public", second(3))
	w.write(3, "local", 7, "public", second(2).Add(900*time.Microsecond))
	w.write(2, "local", 7, "public", second(2).Add(100*time.Microsecond))
	w.write(1, "local", 7, "public", second(1))

	if pages, want := walk(t, w.user(7), 2), [][]int64{{4}, {3, 2}, {1}}; !reflect.DeepEqual(pages, want) {
		t.Fatalf("pages = %v, want %v", pages, want)
	}
}

// More posts in one millisecond than a page holds: no cut inside them is
// safe, so the page grows to take them all. This is the only case in which a
// page exceeds its limit.
func TestMorePostsInOneMillisecondThanAPageHolds(t *testing.T) {
	for _, older := range []int{0, 1, 3} {
		for _, run := range []int{3, 4, 5, 9, 40} {
			t.Run(fmt.Sprintf("%d in one millisecond, %d older", run, older), func(t *testing.T) {
				w := newWorld(t)
				for id := int64(1); id <= int64(older); id++ {
					w.publish(id, "local", 7, "public", second(id))
				}
				for i := 0; i < run; i++ {
					w.publish(int64(100+i), "local", 7, "public", second(50))
				}
				w.publish(999, "local", 7, "public", second(60))

				pages := walk(t, w.public(), 2)
				if !reflect.DeepEqual(pages[0], []int64{999}) {
					t.Fatalf("page 1 = %v, want [999]: a page stops before a run it cannot hold", pages[0])
				}
				if len(pages[1]) != run {
					t.Fatalf("page 2 has %d posts, want the whole run of %d", len(pages[1]), run)
				}
				all := flatten(pages)
				if len(all) != run+older+1 || hasRepeat(all) {
					t.Fatalf("pages = %v, want %d distinct posts", pages, run+older+1)
				}
				wantIDs(t, "posts older than the run", all[1+run:], descending(int64(older), 1)...)
			})
		}
	}
}

func sameSet(got []int64, want ...int64) bool {
	g := append([]int64(nil), got...)
	sort.Slice(g, func(i, j int) bool { return g[i] > g[j] })
	return reflect.DeepEqual(g, want)
}

func hasRepeat(ids []int64) bool {
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			return true
		}
		seen[id] = true
	}
	return false
}

// ---- errors ----

func TestInvalidRequests(t *testing.T) {
	w := newWorld(t)
	for _, id := range []int64{0, -1} {
		if _, err := w.svc.GetHome(ctx, id, usecase.PageRequest{}); !errors.Is(err, usecase.ErrInvalidArgument) {
			t.Errorf("GetHome(%d) error = %v, want ErrInvalidArgument", id, err)
		}
		if _, err := w.svc.GetUser(ctx, id, usecase.PageRequest{}); !errors.Is(err, usecase.ErrInvalidArgument) {
			t.Errorf("GetUser(%d) error = %v, want ErrInvalidArgument", id, err)
		}
	}
}

func TestReadsReportOutagesAsUnavailable(t *testing.T) {
	outage := errors.New("down")
	for name, breakIt := range map[string]func(*world){
		"store":    func(w *world) { w.store.Err = outage },
		"post-svc": func(w *world) { w.posts.Err = outage },
	} {
		w := newWorld(t)
		w.publish(1, "local", 7, "public", second(1))
		breakIt(w)
		for what, read := range map[string]reader{"home": w.home(7), "user": w.user(7), "public": w.public()} {
			_, err := read(usecase.PageRequest{})
			if !errors.Is(err, usecase.ErrUnavailable) || !errors.Is(err, outage) || errors.Is(err, usecase.ErrInvalidArgument) {
				t.Errorf("%s down, read %s: error = %v, want ErrUnavailable carrying the cause", name, what, err)
			}
		}
	}
}
