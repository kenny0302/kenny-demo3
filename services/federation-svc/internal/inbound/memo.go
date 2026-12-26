package inbound

import (
	"sync"
	"time"

	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

const (
	// lookupInterval is how long a directory answer for one actor URI is
	// reused before the actor's server is asked again. It is the pace of
	// outbound fetches per actor, and the longest a remote key rotation or
	// a recovered actor server goes unnoticed.
	lookupInterval = time.Minute

	// maxLookups bounds the memory the answers take (an answer is at most
	// some 15 KiB of remote-chosen text). Beyond it the oldest answers make
	// room, which only costs an earlier refetch.
	maxLookups = 1024
)

// lookup is one remembered answer of the remote actor directory.
type lookup struct {
	at    time.Time
	actor repo.RemoteActor
	err   error
}

// lookupMemo remembers directory answers by actor URI for lookupInterval,
// in this process only. It keeps time by the caller's clock and never looks
// at the store, so a skew between our clock and the database's cannot
// switch it off.
type lookupMemo struct {
	mu      sync.Mutex
	answers map[string]lookup
}

func newLookupMemo() *lookupMemo {
	return &lookupMemo{answers: make(map[string]lookup)}
}

func (m *lookupMemo) get(actorURI string, now time.Time) (lookup, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.answers[actorURI]
	if !ok || expired(l, now) {
		return lookup{}, false
	}
	return l, true
}

func (m *lookupMemo) put(actorURI string, l lookup, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, replacing := m.answers[actorURI]; !replacing && len(m.answers) >= maxLookups {
		m.makeRoom(now)
	}
	m.answers[actorURI] = l
}

// makeRoom drops the expired answers and, if that frees nothing, the oldest
// one.
func (m *lookupMemo) makeRoom(now time.Time) {
	var oldest string
	var oldestAt time.Time
	for uri, l := range m.answers {
		if expired(l, now) {
			delete(m.answers, uri)
			continue
		}
		if oldest == "" || l.at.Before(oldestAt) {
			oldest, oldestAt = uri, l.at
		}
	}
	if len(m.answers) >= maxLookups {
		delete(m.answers, oldest)
	}
}

// expired also treats an answer from the future (the clock stepped back) as
// expired, so a clock change cannot pin an answer in place.
func expired(l lookup, now time.Time) bool {
	age := now.Sub(l.at)
	return age < 0 || age >= lookupInterval
}
