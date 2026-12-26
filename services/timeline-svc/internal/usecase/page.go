package usecase

import (
	"context"
	"math"
	"time"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
)

// This file is the one place in timeline-svc that knows how a timeline is cut
// into pages: what a cursor is, and what a limit means.
//
// A page holds the entries strictly older than the request's Before, newest
// first. NextCursor is the Cursor of the last entry read from the store for
// that page, whether or not its post could still be shown, so handing it back
// as Before always moves on.
//
// The cursor on the wire is a timestamp and nothing else, so it cannot tell
// apart two posts created in the same millisecond. Cutting a page between two
// such posts would lose the second one for good. A page therefore always ends
// where the millisecond changes, which costs exactness in its size:
//   - it may be shorter than the limit (the page stops before a run of
//     same-millisecond posts that would not fit whole);
//   - it is longer than the limit only when more than limit posts share one
//     millisecond, since no cut inside that run is safe.
//
// What a timestamp cursor still cannot do:
//   - a Before that the caller made up, instead of echoing a NextCursor, is
//     truncated to the millisecond like any other, so posts in that same
//     millisecond are not returned;
//   - an entry that enters a timeline after a page was served, at exactly the
//     millisecond that page ended on, is not on the next page (it shows when
//     the timeline is read again from the top).
//
// Closing those takes a cursor that also names the post, which means a change
// to the proto.

// Cursor is a position in a timeline: a post's creation time in Unix
// milliseconds. Timelines are ordered by it and paged with it. The Redis
// adapter persists it as the ZSET score, so its unit cannot change without
// migrating stored timelines.
type Cursor int64

// Newest is the cursor that every entry is older than: reading before Newest
// starts at the top of a timeline.
const Newest Cursor = math.MaxInt64

// CursorOf returns the position of a post created at t.
func CursorOf(t time.Time) Cursor { return Cursor(t.UnixMilli()) }

// Time returns the instant c stands for, and the zero time for Newest.
func (c Cursor) Time() time.Time {
	if c == Newest {
		return time.Time{}
	}
	return time.UnixMilli(int64(c)).UTC()
}

const (
	DefaultPageSize = 50
	MaxPageSize     = 100
)

// PageRequest selects a page of a timeline. The zero value asks for the first
// page at the default size.
type PageRequest struct {
	// Limit is the page size wanted. Below 1 means DefaultPageSize; above
	// MaxPageSize means MaxPageSize.
	Limit int64
	// Before is the NextCursor of the previous page; zero starts from the
	// newest post.
	Before time.Time
}

// Page is one page of a timeline, newest post first.
type Page struct {
	Posts []*postv1.Post
	// HasMore reports that older entries exist. When it is false NextCursor
	// is zero; when it is true Posts is not empty.
	HasMore    bool
	NextCursor time.Time
}

func (r PageRequest) limit() int {
	switch {
	case r.Limit <= 0:
		return DefaultPageSize
	case r.Limit > MaxPageSize:
		return MaxPageSize
	default:
		return int(r.Limit)
	}
}

func (r PageRequest) before() Cursor {
	if r.Before.IsZero() {
		return Newest
	}
	return CursorOf(r.Before)
}

// row is one position of a timeline during a read. post is set when the
// source had the post at hand, which spares looking it up.
type row struct {
	Entry
	post *postv1.Post
}

// source reads up to n rows of one timeline strictly older than before,
// newest first. Fewer than n rows means the timeline ends there.
type source func(ctx context.Context, before Cursor, n int) ([]row, error)

// cut reads the rows of the page that starts before the given cursor, and
// reports whether the timeline goes on after them.
func cut(ctx context.Context, read source, before Cursor, limit int) ([]row, bool, error) {
	// One row past the limit is enough to see both whether more exist and
	// whether the page would end inside a run of equal cursors.
	for n := limit + 1; ; n *= 2 {
		rows, err := read(ctx, before, n)
		if err != nil {
			return nil, false, err
		}
		if len(rows) <= limit {
			return rows, false, nil
		}
		if end := pageEnd(rows, limit); end > 0 {
			return rows[:end], true, nil
		}
		if len(rows) < n {
			return rows, false, nil // one run, and the timeline ends with it
		}
		// Every row read shares one cursor. Read further to find where the
		// run ends; the timeline caps bound how far that can go.
	}
}

// pageEnd returns how many of rows make a page that does not end inside a run
// of equal cursors: as many as possible up to limit, failing that as few as
// possible above it. It returns 0 when all rows share one cursor. It needs
// len(rows) > limit.
func pageEnd(rows []row, limit int) int {
	for i := limit; i > 0; i-- {
		if rows[i-1].At != rows[i].At {
			return i
		}
	}
	for i := limit + 1; i < len(rows); i++ {
		if rows[i-1].At != rows[i].At {
			return i
		}
	}
	return 0
}
