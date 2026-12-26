package inbound

import (
	"fmt"
	"testing"
	"time"
)

// The memo is filled by unauthenticated requests, so it must not grow
// without bound however many distinct actor URIs are thrown at it.
func TestLookupMemoIsBounded(t *testing.T) {
	m := newLookupMemo()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 3*maxLookups; i++ {
		now = now.Add(time.Millisecond)
		m.put(fmt.Sprintf("https://remote.example/users/%d", i), lookup{at: now}, now)
		if len(m.answers) > maxLookups {
			t.Fatalf("memo holds %d answers after %d puts, limit is %d", len(m.answers), i+1, maxLookups)
		}
	}
	// The newest answers are the ones kept.
	if _, ok := m.get(fmt.Sprintf("https://remote.example/users/%d", 3*maxLookups-1), now); !ok {
		t.Error("the most recent answer was evicted")
	}
	if _, ok := m.get("https://remote.example/users/0", now); ok {
		t.Error("the oldest answer survived a full memo")
	}
}

func TestLookupMemoForgetsAfterTheInterval(t *testing.T) {
	m := newLookupMemo()
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	m.put("a", lookup{at: t0}, t0)

	for _, tc := range []struct {
		at   time.Duration
		want bool
	}{
		{0, true},
		{lookupInterval - time.Second, true},
		{lookupInterval, false},
		{24 * time.Hour, false},
		{-time.Second, false}, // the clock stepped back: do not trust the answer's age
	} {
		if _, ok := m.get("a", t0.Add(tc.at)); ok != tc.want {
			t.Errorf("get at +%v = %v, want %v", tc.at, ok, tc.want)
		}
	}
}
