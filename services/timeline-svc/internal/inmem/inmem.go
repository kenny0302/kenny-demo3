// Package inmem holds in-memory adapters of the three interfaces the timeline
// use case depends on (usecase.Store, usecase.Followers, usecase.Posts). They
// let the use case and the adapters around it be tested without Redis or the
// neighbouring services.
//
// Each adapter has an Err field: set it and every call fails with that error,
// which is how tests play an outage.
package inmem

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"sync"
	"time"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

// Store is the in-memory adapter of usecase.Store. It mirrors what the Redis
// adapter's sorted sets do, down to the order of entries that share a cursor;
// storetest checks it.
type Store struct {
	Err error

	homeCap int64

	mu        sync.Mutex
	timelines map[usecase.Timeline]map[int64]usecase.Cursor // post id -> position
}

// NewStore returns an empty store whose home timelines keep homeCap entries.
func NewStore(homeCap int64) *Store {
	return &Store{homeCap: homeCap, timelines: make(map[usecase.Timeline]map[int64]usecase.Cursor)}
}

var errInvalidTimeline = errors.New("inmem: invalid timeline")

func (s *Store) Add(_ context.Context, e usecase.Entry, to ...usecase.Timeline) error {
	if s.Err != nil {
		return s.Err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, tl := range to {
		limit := tl.Cap(s.homeCap)
		if limit == 0 {
			return errInvalidTimeline
		}
		members := s.timelines[tl]
		if members == nil {
			members = make(map[int64]usecase.Cursor)
			s.timelines[tl] = members
		}
		members[e.PostID] = e.At
		if int64(len(members)) > limit {
			for _, old := range newestFirst(members)[limit:] {
				delete(members, old.PostID)
			}
		}
	}
	return nil
}

func (s *Store) Range(_ context.Context, tl usecase.Timeline, before usecase.Cursor, limit int) ([]usecase.Entry, error) {
	if s.Err != nil {
		return nil, s.Err
	}
	if tl.Cap(s.homeCap) == 0 {
		return nil, errInvalidTimeline
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []usecase.Entry
	for _, e := range newestFirst(s.timelines[tl]) {
		if len(out) >= limit {
			break
		}
		if e.At < before {
			out = append(out, e)
		}
	}
	return out, nil
}

// newestFirst orders entries the way Redis returns a sorted set in reverse:
// by score, and within a score by member compared as a string.
func newestFirst(members map[int64]usecase.Cursor) []usecase.Entry {
	out := make([]usecase.Entry, 0, len(members))
	for id, at := range members {
		out = append(out, usecase.Entry{PostID: id, At: at})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].At != out[j].At {
			return out[i].At > out[j].At
		}
		return strconv.FormatInt(out[i].PostID, 10) > strconv.FormatInt(out[j].PostID, 10)
	})
	return out
}

// Followers is the in-memory adapter of usecase.Followers.
type Followers struct {
	Err error

	mu        sync.Mutex
	followers map[actor][]int64
}

type actor struct {
	kind string
	id   int64
}

func NewFollowers() *Followers {
	return &Followers{followers: make(map[actor][]int64)}
}

// Set records the local accounts whose follow of the given actor is accepted.
func (f *Followers) Set(actorKind string, actorID int64, followerAccountIDs ...int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.followers[actor{actorKind, actorID}] = followerAccountIDs
}

func (f *Followers) LocalFollowerIDs(_ context.Context, actorKind string, actorID int64) ([]int64, error) {
	if f.Err != nil {
		return nil, f.Err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.followers[actor{actorKind, actorID}]...), nil
}

// Posts is the in-memory adapter of usecase.Posts: a stand-in for post-svc's
// table of posts.
type Posts struct {
	Err error

	mu    sync.Mutex
	posts map[int64]*postv1.Post
}

func NewPosts() *Posts {
	return &Posts{posts: make(map[int64]*postv1.Post)}
}

// Put stores posts, replacing any with the same id.
func (p *Posts) Put(posts ...*postv1.Post) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, post := range posts {
		p.posts[post.GetId()] = post
	}
}

// Delete removes posts, as an author deleting them would.
func (p *Posts) Delete(ids ...int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, id := range ids {
		delete(p.posts, id)
	}
}

// ByIDs answers in ascending id order, which is unrelated to timeline order,
// so that callers cannot lean on the order of the answer.
func (p *Posts) ByIDs(_ context.Context, ids []int64) ([]*postv1.Post, error) {
	if p.Err != nil {
		return nil, p.Err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []*postv1.Post
	for _, id := range ids {
		if post, ok := p.posts[id]; ok {
			out = append(out, post)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetId() < out[j].GetId() })
	return out, nil
}

func (p *Posts) RecentByActor(_ context.Context, actorID int64, before time.Time, limit int) ([]*postv1.Post, error) {
	if p.Err != nil {
		return nil, p.Err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []*postv1.Post
	for _, post := range p.posts {
		if post.GetActorKind() != "local" || post.GetActorId() != actorID {
			continue
		}
		if !before.IsZero() && !post.GetCreatedAt().AsTime().Before(before) {
			continue
		}
		out = append(out, post)
	}
	sort.Slice(out, func(i, j int) bool {
		ti, tj := out[i].GetCreatedAt().AsTime(), out[j].GetCreatedAt().AsTime()
		if !ti.Equal(tj) {
			return ti.After(tj)
		}
		return out[i].GetId() > out[j].GetId()
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
