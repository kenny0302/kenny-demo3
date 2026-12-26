// Package usecase is the timeline module: it decides which timelines a new
// post lands in, seeds a home timeline when a follow is accepted, and serves
// timelines page by page.
//
// Fan-out of a created post:
//
//	author   visibility           user(author)  public  home(author)  home(each local follower)
//	local    public               yes           yes     yes           yes
//	local    unlisted, followers  yes           no      yes           yes
//	remote   any                  no            no      no            yes
//
// Reading user(author) shows its public and unlisted posts only.
//
// Timelines hold post ids only. A read takes ids from the store and gets the
// posts themselves from post-svc in one round-trip; page.go says how a
// timeline is cut into pages.
//
// What the module needs from Redis, social-svc and post-svc it asks through
// the Store, Followers and Posts interfaces in ports.go.
package usecase

import (
	"context"
	"errors"
	"fmt"
	"time"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	"github.com/kenny0302/plaza/pkg/events"
)

var (
	// ErrInvalidArgument marks a request that can never succeed as sent.
	ErrInvalidArgument = errors.New("timeline: invalid argument")
	// ErrUnavailable marks a failure of the store or of another service: the
	// request was fine and may be retried.
	ErrUnavailable = errors.New("timeline: dependency unavailable")
)

// Values of the kind, visibility and state fields of the event catalog.
const (
	actorLocal         = "local"
	visibilityPublic   = "public"
	visibilityUnlisted = "unlisted"
	followAccepted     = "accepted"
)

// maxScan bounds how many entries one read takes while looking for the next
// post that can be shown behind a stretch of posts that cannot.
const maxScan = 1000

// seedSize is how many of the followee's latest posts a new follower's home
// starts with, so that it is not empty until the followee posts again.
const seedSize = 50

type Service struct {
	store     Store
	followers Followers
	posts     Posts
}

func NewService(store Store, followers Followers, posts Posts) *Service {
	return &Service{store: store, followers: followers, posts: posts}
}

// OnPostCreated puts a new post into every timeline it belongs to (see the
// package comment for which). Handling the same event again changes nothing.
func (s *Service) OnPostCreated(ctx context.Context, e events.PostCreated) error {
	p := e.Post
	entry := Entry{PostID: p.ID, At: CursorOf(p.CreatedAt)}

	// The author's own timelines come first and on their own: they need
	// nothing from social-svc, so they must not wait for it.
	if own := authorTimelines(p); len(own) > 0 {
		if err := s.store.Add(ctx, entry, own...); err != nil {
			return unavailable("add post to its author's timelines", err)
		}
	}

	followers, err := s.followers.LocalFollowerIDs(ctx, p.ActorKind, p.ActorID)
	if err != nil {
		return unavailable("list followers", err)
	}
	homes := make([]Timeline, len(followers))
	for i, id := range followers {
		homes[i] = Home(id)
	}
	if err := s.store.Add(ctx, entry, homes...); err != nil {
		return unavailable("add post to follower homes", err)
	}
	return nil
}

// authorTimelines lists where a post goes whoever follows its author. A remote
// author has no timelines here: remote posts only reach their local followers.
func authorTimelines(p events.Post) []Timeline {
	if p.ActorKind != actorLocal {
		return nil
	}
	// Authors read their own posts in their home, followers or not.
	tls := []Timeline{User(p.ActorID), Home(p.ActorID)}
	if p.Visibility == visibilityPublic {
		tls = append(tls, Public())
	}
	return tls
}

// OnFollowed seeds the follower's home with the followee's latest posts once
// a follow between two local accounts is accepted. Pending follows and follows
// that involve a remote actor are ignored.
func (s *Service) OnFollowed(ctx context.Context, e events.Followed) error {
	if e.State != followAccepted || e.FollowerKind != actorLocal || e.FolloweeKind != actorLocal {
		return nil
	}
	posts, err := s.posts.RecentByActor(ctx, e.FolloweeID, time.Time{}, seedSize)
	if err != nil {
		return unavailable("list posts of followee", err)
	}
	home := Home(e.FollowerID)
	for _, p := range posts {
		if err := s.store.Add(ctx, entryOf(p), home); err != nil {
			return unavailable("seed home", err)
		}
	}
	return nil
}

// GetHome returns a page of the home timeline of a local account.
func (s *Service) GetHome(ctx context.Context, accountID int64, req PageRequest) (Page, error) {
	if accountID <= 0 {
		return Page{}, fmt.Errorf("%w: account id required", ErrInvalidArgument)
	}
	return s.page(ctx, req, s.stored(Home(accountID)), anyPost)
}

// GetUser returns a page of the posts of a local actor that anyone may read:
// the public and the unlisted ones. The request does not say who is asking,
// so posts for followers only are never part of it; followers read those in
// their home.
func (s *Service) GetUser(ctx context.Context, actorID int64, req PageRequest) (Page, error) {
	if actorID <= 0 {
		return Page{}, fmt.Errorf("%w: actor id required", ErrInvalidArgument)
	}
	return s.page(ctx, req, s.userPosts(actorID), readableByAnyone)
}

// GetPublic returns a page of the instance's public timeline.
func (s *Service) GetPublic(ctx context.Context, req PageRequest) (Page, error) {
	return s.page(ctx, req, s.stored(Public()), anyPost)
}

func anyPost(*postv1.Post) bool { return true }

func readableByAnyone(p *postv1.Post) bool {
	return p.GetVisibility() == visibilityPublic || p.GetVisibility() == visibilityUnlisted
}

// page serves one request from the given source, leaving out the posts that
// show rejects and the ones that no longer exist.
func (s *Service) page(ctx context.Context, req PageRequest, read source, show func(*postv1.Post) bool) (Page, error) {
	limit, before := req.limit(), req.before()
	// n is how many entries the next read asks for: limit for a page, more
	// while scanning for where the next page starts.
	n := limit
	for {
		rows, hasMore, err := cut(ctx, read, before, n)
		if err != nil {
			return Page{}, err
		}
		posts, first, err := s.hydrate(ctx, rows, show)
		if err != nil {
			return Page{}, err
		}
		switch {
		case n > limit && first >= 0:
			// The scan found a post. Read a page of the size asked for
			// starting at that post's millisecond; the scan itself may hold
			// more posts than a page takes.
			before, n = rows[first].At+1, limit
		case !hasMore:
			return Page{Posts: posts}, nil
		case first >= 0:
			// The cursor comes from the rows read, not from the posts that
			// can be shown: deleted posts must not stall paging.
			return Page{Posts: posts, HasMore: true, NextCursor: rows[len(rows)-1].At.Time()}, nil
		default:
			// Nothing of what was read can be shown. Move on instead of
			// answering with an empty page that says there is more, and
			// look further each time: a long stretch of deleted posts must
			// not cost one round-trip per page.
			before, n = rows[len(rows)-1].At, min(2*n, maxScan)
		}
	}
}

// stored reads a timeline from the store.
func (s *Service) stored(tl Timeline) source {
	return func(ctx context.Context, before Cursor, n int) ([]row, error) {
		entries, err := s.store.Range(ctx, tl, before, n)
		if err != nil {
			return nil, unavailable("read "+tl.String(), err)
		}
		rows := make([]row, len(entries))
		for i, e := range entries {
			rows[i] = row{Entry: e}
		}
		return rows, nil
	}
}

// userPosts reads the posts of an actor. The stored User timeline is only a
// cache of the actor's newest posts, so it answers a read only when it covers
// all of it. When the cache ends inside the read, the whole read is answered
// by post-svc, which knows every post: the timeline does not end where the
// cache does.
func (s *Service) userPosts(actorID int64) source {
	cached := s.stored(User(actorID))
	return func(ctx context.Context, before Cursor, n int) ([]row, error) {
		rows, err := cached(ctx, before, n)
		if err != nil || len(rows) == n {
			return rows, err
		}
		// before is a whole millisecond, so post-svc's "created before" and
		// the store's "cursor below" select the same posts.
		posts, err := s.posts.RecentByActor(ctx, actorID, before.Time(), n)
		if err != nil {
			return nil, unavailable("list posts of actor", err)
		}
		rows = make([]row, len(posts))
		for i, p := range posts {
			rows[i] = row{Entry: entryOf(p), post: p}
		}
		return rows, nil
	}
}

// hydrate turns rows into the posts to show, keeping their order. Rows whose
// post no longer exists, or that show rejects, are left out. first is the
// index of the first row that made it, -1 if none did.
func (s *Service) hydrate(ctx context.Context, rows []row, show func(*postv1.Post) bool) (posts []*postv1.Post, first int, err error) {
	var ids []int64
	for _, r := range rows {
		if r.post == nil {
			ids = append(ids, r.PostID)
		}
	}
	var byID map[int64]*postv1.Post
	if len(ids) > 0 {
		found, err := s.posts.ByIDs(ctx, ids)
		if err != nil {
			return nil, -1, unavailable("hydrate posts", err)
		}
		byID = make(map[int64]*postv1.Post, len(found))
		for _, p := range found {
			byID[p.GetId()] = p
		}
	}
	posts, first = make([]*postv1.Post, 0, len(rows)), -1
	for i, r := range rows {
		p := r.post
		if p == nil {
			p = byID[r.PostID]
		}
		if p == nil || !show(p) {
			continue
		}
		if first < 0 {
			first = i
		}
		posts = append(posts, p)
	}
	return posts, first, nil
}

func entryOf(p *postv1.Post) Entry {
	return Entry{PostID: p.GetId(), At: CursorOf(p.GetCreatedAt().AsTime())}
}

func unavailable(what string, err error) error {
	return fmt.Errorf("%w: %s: %w", ErrUnavailable, what, err)
}
