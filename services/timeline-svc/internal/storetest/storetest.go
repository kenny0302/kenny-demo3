// Package storetest states, as tests, what every adapter of usecase.Store must
// do. Each adapter's own test file runs it, so the in-memory adapter that the
// rest of the tests rely on and the Redis adapter that production runs are
// held to the same behaviour.
package storetest

import (
	"context"
	"testing"

	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

// HomeCap is the home timeline size the suite asks every store for: small, so
// that eviction is cheap to reach.
const HomeCap = 3

// Run checks the store that newStore returns. newStore is called once per
// subtest and must return an empty store whose home timelines keep HomeCap
// entries.
func Run(t *testing.T, newStore func(t *testing.T) usecase.Store) {
	ctx := context.Background()
	home, user, public := usecase.Home(7), usecase.User(7), usecase.Public()

	add := func(t *testing.T, s usecase.Store, id int64, at usecase.Cursor, to ...usecase.Timeline) {
		t.Helper()
		if err := s.Add(ctx, usecase.Entry{PostID: id, At: at}, to...); err != nil {
			t.Fatalf("Add(post %d at %d): %v", id, at, err)
		}
	}
	read := func(t *testing.T, s usecase.Store, tl usecase.Timeline, before usecase.Cursor, limit int) []usecase.Entry {
		t.Helper()
		got, err := s.Range(ctx, tl, before, limit)
		if err != nil {
			t.Fatalf("Range(%v): %v", tl, err)
		}
		return got
	}
	wantIDs := func(t *testing.T, got []usecase.Entry, want ...int64) {
		t.Helper()
		ids := make([]int64, len(got))
		for i, e := range got {
			ids[i] = e.PostID
		}
		if len(ids) != len(want) {
			t.Fatalf("post ids = %v, want %v", ids, want)
		}
		for i := range want {
			if ids[i] != want[i] {
				t.Fatalf("post ids = %v, want %v", ids, want)
			}
		}
	}

	t.Run("an empty timeline reads as empty", func(t *testing.T) {
		s := newStore(t)
		wantIDs(t, read(t, s, home, usecase.Newest, 10))
	})

	t.Run("entries come newest first whatever the order they were added in", func(t *testing.T) {
		s := newStore(t)
		add(t, s, 2, 2000, public)
		add(t, s, 1, 1000, public)
		add(t, s, 3, 3000, public)
		got := read(t, s, public, usecase.Newest, 10)
		wantIDs(t, got, 3, 2, 1)
		if got[0].At != 3000 || got[2].At != 1000 {
			t.Fatalf("entries = %v, want their cursors back unchanged", got)
		}
	})

	t.Run("before is exclusive", func(t *testing.T) {
		s := newStore(t)
		add(t, s, 1, 1000, public)
		add(t, s, 2, 2000, public)
		add(t, s, 3, 3000, public)
		wantIDs(t, read(t, s, public, 3000, 10), 2, 1)
		wantIDs(t, read(t, s, public, 3001, 10), 3, 2, 1)
		wantIDs(t, read(t, s, public, 1000, 10))
	})

	t.Run("limit bounds the answer and a limit below 1 returns nothing", func(t *testing.T) {
		s := newStore(t)
		add(t, s, 1, 1000, public)
		add(t, s, 2, 2000, public)
		add(t, s, 3, 3000, public)
		wantIDs(t, read(t, s, public, usecase.Newest, 2), 3, 2)
		wantIDs(t, read(t, s, public, usecase.Newest, 0))
		wantIDs(t, read(t, s, public, usecase.Newest, -1))
	})

	t.Run("adding the same post again keeps one entry", func(t *testing.T) {
		s := newStore(t)
		add(t, s, 1, 1000, public)
		add(t, s, 1, 1000, public)
		wantIDs(t, read(t, s, public, usecase.Newest, 10), 1)
	})

	t.Run("adding a post again at another cursor moves it", func(t *testing.T) {
		s := newStore(t)
		add(t, s, 1, 1000, public)
		add(t, s, 2, 2000, public)
		add(t, s, 1, 3000, public)
		got := read(t, s, public, usecase.Newest, 10)
		wantIDs(t, got, 1, 2)
		if got[0].At != 3000 {
			t.Fatalf("post 1 is at %d, want 3000", got[0].At)
		}
	})

	t.Run("one Add reaches every timeline listed and no other", func(t *testing.T) {
		s := newStore(t)
		add(t, s, 1, 1000, home, user, public)
		for _, tl := range []usecase.Timeline{home, user, public} {
			wantIDs(t, read(t, s, tl, usecase.Newest, 10), 1)
		}
		// Same id, other kind, and same kind, other id: all distinct timelines.
		wantIDs(t, read(t, s, usecase.Home(8), usecase.Newest, 10))
		wantIDs(t, read(t, s, usecase.User(8), usecase.Newest, 10))
	})

	t.Run("Add to no timeline does nothing", func(t *testing.T) {
		s := newStore(t)
		add(t, s, 1, 1000)
		for _, tl := range []usecase.Timeline{home, user, public} {
			wantIDs(t, read(t, s, tl, usecase.Newest, 10))
		}
	})

	t.Run("entries sharing a cursor are all kept, ordered by the post id as a string", func(t *testing.T) {
		s := newStore(t)
		add(t, s, 9, 1000, public)
		add(t, s, 10, 1000, public)
		add(t, s, 100, 1000, public)
		// "9" > "100" > "10" as strings.
		wantIDs(t, read(t, s, public, usecase.Newest, 10), 9, 100, 10)
		wantIDs(t, read(t, s, public, 1000, 10))
	})

	t.Run("a home timeline keeps its cap, evicting the oldest", func(t *testing.T) {
		s := newStore(t)
		for id := int64(1); id <= HomeCap+2; id++ {
			add(t, s, id, usecase.Cursor(id*1000), home)
		}
		wantIDs(t, read(t, s, home, usecase.Newest, 10), 5, 4, 3)
	})

	t.Run("an entry older than everything in a full timeline is evicted at once", func(t *testing.T) {
		s := newStore(t)
		for id := int64(2); id <= HomeCap+1; id++ {
			add(t, s, id, usecase.Cursor(id*1000), home)
		}
		add(t, s, 1, 1000, home)
		wantIDs(t, read(t, s, home, usecase.Newest, 10), 4, 3, 2)
	})

	t.Run("the cap is per timeline", func(t *testing.T) {
		s := newStore(t)
		for id := int64(1); id <= HomeCap+2; id++ {
			add(t, s, id, usecase.Cursor(id*1000), home, usecase.Home(8), user)
		}
		wantIDs(t, read(t, s, home, usecase.Newest, 10), 5, 4, 3)
		wantIDs(t, read(t, s, usecase.Home(8), usecase.Newest, 10), 5, 4, 3)
		wantIDs(t, read(t, s, user, usecase.Newest, 10), 5, 4, 3, 2, 1)
	})

	// The literal sizes are on purpose: they are how much data production
	// keeps, and changing them should take editing a test.
	for _, tc := range []struct {
		tl   usecase.Timeline
		size int64
	}{
		{user, 200},
		{public, 5000},
	} {
		t.Run("a "+tc.tl.String()+" timeline keeps its cap, evicting the oldest", func(t *testing.T) {
			s := newStore(t)
			for id := int64(1); id <= tc.size+1; id++ {
				add(t, s, id, usecase.Cursor(id*1000), tc.tl)
			}
			if got := read(t, s, tc.tl, usecase.Newest, int(tc.size)+10); int64(len(got)) != tc.size {
				t.Fatalf("timeline holds %d entries, want %d", len(got), tc.size)
			}
			wantIDs(t, read(t, s, tc.tl, usecase.Newest, 1), tc.size+1)
			// Post 1 was the oldest and is gone; post 2 is now the last.
			wantIDs(t, read(t, s, tc.tl, 3000, 10), 2)
		})
	}

	t.Run("the zero Timeline is rejected", func(t *testing.T) {
		s := newStore(t)
		if err := s.Add(ctx, usecase.Entry{PostID: 1, At: 1000}, usecase.Timeline{}); err == nil {
			t.Fatal("Add to the zero Timeline succeeded")
		}
		if _, err := s.Range(ctx, usecase.Timeline{}, usecase.Newest, 10); err == nil {
			t.Fatal("Range of the zero Timeline succeeded")
		}
	})
}
