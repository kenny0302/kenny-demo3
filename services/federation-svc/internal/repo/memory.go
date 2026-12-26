package repo

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Memory is the in-memory adapter: the same methods as Repo with the same
// observable semantics (claim leases, idempotent enqueue, terminal statuses,
// upsert by actor URI), holding everything in maps. Tests of the modules
// that sit on the store run against it instead of Postgres.
//
// It is not a test double with scripted answers: behaviour that the SQL
// gives Repo is implemented here by hand, so a change to one adapter's
// semantics has to be made in the other.
type Memory struct {
	mu           sync.Mutex
	now          func() time.Time      // stands in for SQL now()
	localActors  map[string]LocalActor // by username
	localPosts   map[int64]LocalPost
	followers    map[int64][]DeliveryTarget // by local actor id
	remoteActors map[string]RemoteActor     // by actor URI
	processed    map[string]string          // activity id -> type
	deliveries   []*DeliveryRow
	nextID       int64
}

// DeliveryRow is a federation_deliveries row as Memory holds it, exposed so
// tests can assert on the queue's state.
type DeliveryRow struct {
	Delivery
	Status      DeliveryStatus
	HTTPStatus  int
	Error       string
	NextRetryAt time.Time
}

func NewMemory() *Memory {
	return &Memory{
		now:          time.Now,
		localActors:  make(map[string]LocalActor),
		localPosts:   make(map[int64]LocalPost),
		followers:    make(map[int64][]DeliveryTarget),
		remoteActors: make(map[string]RemoteActor),
		processed:    make(map[string]string),
	}
}

// SetClock replaces the store's clock, which stands in for SQL now(). Tests
// move it to make a retry due, a lease expire or a cached actor stale.
func (m *Memory) SetClock(now func() time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = now
}

// AddLocalActor seeds an accounts row.
func (m *Memory) AddLocalActor(a LocalActor) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.localActors[a.Username] = a
}

// AddLocalPost seeds a local, not deleted posts row.
func (m *Memory) AddLocalPost(p LocalPost) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.localPosts[p.ID] = p
}

// AddRemoteFollower seeds an accepted follow of a local actor by a remote one.
func (m *Memory) AddRemoteFollower(localActorID int64, t DeliveryTarget) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.followers[localActorID] = append(m.followers[localActorID], t)
}

// Deliveries returns a snapshot of the queue, in insertion order.
func (m *Memory) Deliveries() []DeliveryRow {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]DeliveryRow, len(m.deliveries))
	for i, d := range m.deliveries {
		out[i] = *d
	}
	return out
}

// RemoteActors returns a snapshot of the cached remote actors, by actor URI.
func (m *Memory) RemoteActors() map[string]RemoteActor {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]RemoteActor, len(m.remoteActors))
	for k, v := range m.remoteActors {
		out[k] = v
	}
	return out
}

func (m *Memory) FindLocalActorByUsername(_ context.Context, username string) (LocalActor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.localActors[username]
	if !ok {
		return LocalActor{}, ErrNotFound
	}
	return a, nil
}

func (m *Memory) FindLocalPostByID(_ context.Context, id int64) (LocalPost, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.localPosts[id]
	if !ok {
		return LocalPost{}, ErrNotFound
	}
	return p, nil
}

func (m *Memory) RemoteFollowersOf(_ context.Context, localActorID int64) ([]DeliveryTarget, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]DeliveryTarget(nil), m.followers[localActorID]...), nil
}

func (m *Memory) UpsertRemoteActor(_ context.Context, a RemoteActor) (RemoteActor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, exists := m.remoteActors[a.ActorURI]
	if !exists {
		// UNIQUE (username, domain)
		for _, other := range m.remoteActors {
			if other.Username == a.Username && other.Domain == a.Domain {
				return RemoteActor{}, fmt.Errorf("%w: %s@%s", ErrRemoteActorConflict, a.Username, a.Domain)
			}
		}
		m.nextID++
		row = a
		row.ID = m.nextID
	} else {
		// ON CONFLICT (actor_uri) DO UPDATE sets exactly these columns;
		// username and domain keep the values of the first insert.
		row.InboxURL = a.InboxURL
		row.SharedInbox = a.SharedInbox
		row.PublicKeyPEM = a.PublicKeyPEM
		row.PublicKeyID = a.PublicKeyID
		row.DisplayName = a.DisplayName
		row.AvatarURL = a.AvatarURL
	}
	row.FetchedAt = m.now()
	m.remoteActors[a.ActorURI] = row
	// Like the SQL (RETURNING id, fetched_at): the caller's value with the
	// two generated columns filled in.
	a.ID, a.FetchedAt = row.ID, row.FetchedAt
	return a, nil
}

func (m *Memory) FindRemoteActorByURI(_ context.Context, uri string) (RemoteActor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.remoteActors[uri]
	if !ok {
		return RemoteActor{}, ErrNotFound
	}
	return a, nil
}

func (m *Memory) InboxProcessed(_ context.Context, activityID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, seen := m.processed[activityID]
	return seen, nil
}

func (m *Memory) MarkInboxProcessed(_ context.Context, activityID, activityType string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, seen := m.processed[activityID]; seen {
		return true, nil
	}
	m.processed[activityID] = activityType
	return false, nil
}

func (m *Memory) EnqueueDelivery(_ context.Context, d Delivery) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, row := range m.deliveries {
		if row.ActivityID == d.ActivityID && row.TargetInbox == d.TargetInbox {
			return nil // ON CONFLICT (activity_id, target_inbox) DO NOTHING
		}
	}
	m.nextID++
	d.ID = m.nextID
	d.Attempts = 0
	d.Body = append([]byte(nil), d.Body...)
	m.deliveries = append(m.deliveries, &DeliveryRow{
		Delivery:    d,
		Status:      DeliveryPending,
		NextRetryAt: m.now(),
	})
	return nil
}

func (m *Memory) ClaimDeliveries(_ context.Context, limit int, lease time.Duration) ([]Delivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	var due []*DeliveryRow
	for _, row := range m.deliveries {
		if row.Status == DeliveryPending && !row.NextRetryAt.After(now) {
			due = append(due, row)
		}
	}
	sort.SliceStable(due, func(i, j int) bool {
		if !due[i].NextRetryAt.Equal(due[j].NextRetryAt) {
			return due[i].NextRetryAt.Before(due[j].NextRetryAt)
		}
		return due[i].ID < due[j].ID
	})
	if len(due) > limit {
		due = due[:limit]
	}
	out := make([]Delivery, 0, len(due))
	for _, row := range due {
		row.Attempts++
		row.NextRetryAt = now.Add(lease)
		out = append(out, row.Delivery)
	}
	return out, nil
}

func (m *Memory) SettleDelivery(_ context.Context, id int64, s Settlement) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, row := range m.deliveries {
		if row.ID != id {
			continue
		}
		if row.Status != DeliveryPending {
			return nil // WHERE ... AND status = 'pending'
		}
		row.Status = s.Status
		row.HTTPStatus = s.HTTPStatus
		row.Error = s.Error
		row.NextRetryAt = m.now().Add(s.RetryAfter)
		return nil
	}
	return nil
}
