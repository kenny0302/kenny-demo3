package usecase

import (
	"context"
	"fmt"
	"time"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
)

// Kind tells the three sorts of timeline apart.
type Kind uint8

const (
	KindHome   Kind = iota + 1 // what one local account reads: its own posts and those of the actors it follows
	KindUser                   // the posts of one local actor
	KindPublic                 // every public post written on this instance
)

// Timeline names one stored timeline. Build it with Home, User or Public; the
// zero value names nothing and every Store adapter rejects it.
type Timeline struct {
	kind Kind
	id   int64
}

func Home(accountID int64) Timeline { return Timeline{kind: KindHome, id: accountID} }
func User(actorID int64) Timeline   { return Timeline{kind: KindUser, id: actorID} }
func Public() Timeline              { return Timeline{kind: KindPublic} }

func (tl Timeline) Kind() Kind { return tl.kind }

// ID is the account (Home) or actor (User) the timeline belongs to; 0 for Public.
func (tl Timeline) ID() int64 { return tl.id }

func (tl Timeline) String() string {
	switch tl.kind {
	case KindHome:
		return fmt.Sprintf("home(%d)", tl.id)
	case KindUser:
		return fmt.Sprintf("user(%d)", tl.id)
	case KindPublic:
		return "public"
	default:
		return "invalid timeline"
	}
}

// How many entries a timeline keeps. Adding beyond the cap evicts the oldest
// entries, so memory stays bounded however much is posted.
const (
	DefaultHomeCap = 1000
	UserCap        = 200
	PublicCap      = 5000
)

// Cap returns how many entries tl keeps. homeCap is the deployment's size for
// home timelines; anything below 1 means DefaultHomeCap. Both Store adapters
// ask here so that they cannot drift apart. The zero Timeline keeps nothing.
func (tl Timeline) Cap(homeCap int64) int64 {
	switch tl.kind {
	case KindHome:
		if homeCap <= 0 {
			return DefaultHomeCap
		}
		return homeCap
	case KindUser:
		return UserCap
	case KindPublic:
		return PublicCap
	default:
		return 0
	}
}

// Entry is one post's place in a timeline.
type Entry struct {
	PostID int64
	At     Cursor
}

// Store keeps timelines: per timeline, a set of post ids ordered by Cursor.
//
// The Redis adapter (redisrepo) is what production runs; the in-memory adapter
// (inmem) stands in for it in tests. storetest holds the behaviour both must
// show.
type Store interface {
	// Add puts e into each of the timelines, then evicts whatever exceeds the
	// timeline's Cap, oldest first. Adding a post that is already there is
	// harmless: it stays one entry, placed at e.At. No timelines is a no-op.
	//
	// Add is not atomic across timelines. On error some may have been
	// written; adding again is always safe.
	Add(ctx context.Context, e Entry, to ...Timeline) error

	// Range returns up to limit entries of tl that are strictly older than
	// before, newest first. Pass Newest to start from the top. Entries
	// sharing a Cursor come in descending order of the post id's decimal
	// string. A limit below 1 returns nothing.
	//
	// A User timeline is a cache: besides the cap, the adapter may forget it
	// entirely once the actor stops posting. Callers must not read "no
	// entries" as "no posts".
	Range(ctx context.Context, tl Timeline, before Cursor, limit int) ([]Entry, error)
}

// Followers answers who receives an actor's posts.
type Followers interface {
	// LocalFollowerIDs returns the account ids of the local accounts whose
	// follow of the given actor (kind "local" or "remote") is accepted.
	LocalFollowerIDs(ctx context.Context, actorKind string, actorID int64) ([]int64, error)
}

// Posts reads post content, which timelines never store.
type Posts interface {
	// ByIDs returns the posts that still exist among ids, in no particular
	// order. Ids of deleted or unknown posts are simply absent.
	ByIDs(ctx context.Context, ids []int64) ([]*postv1.Post, error)

	// RecentByActor returns up to limit posts of a local actor created
	// strictly before the given time (zero: no bound), newest first. It
	// returns fewer than limit only when there are no more.
	RecentByActor(ctx context.Context, actorID int64, before time.Time, limit int) ([]*postv1.Post, error)
}
