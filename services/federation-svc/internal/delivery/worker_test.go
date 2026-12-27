package delivery_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/pkg/httpsig"
	"github.com/kenny0302/plaza/services/federation-svc/internal/delivery"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/fedtest"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// pollEvery is far shorter than any attempt in these tests, as in
// production (500ms poll, 15s timeout): the queue is polled many times while
// one delivery is in flight.
const pollEvery = 2 * time.Millisecond

// remoteInbox is a remote server's inbox on an httptest listener. It answers
// with whatever respond returns and keeps every request it received.
type remoteInbox struct {
	URL string

	mu       sync.Mutex
	requests []receivedPost
}

type receivedPost struct {
	header http.Header
	host   string
	path   string
	body   []byte
}

func newRemoteInbox(t *testing.T, respond func(n int) int) *remoteInbox {
	t.Helper()
	in := &remoteInbox{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		in.mu.Lock()
		in.requests = append(in.requests, receivedPost{
			header: r.Header.Clone(), host: r.Host, path: r.URL.RequestURI(), body: body,
		})
		n := len(in.requests)
		in.mu.Unlock()
		w.WriteHeader(respond(n))
	}))
	t.Cleanup(srv.Close)
	in.URL = srv.URL + "/inbox"
	return in
}

func (in *remoteInbox) received() []receivedPost {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]receivedPost(nil), in.requests...)
}

func always(status int) func(int) int { return func(int) int { return status } }

// startWorker runs a Worker (4 deliveries at a time, polling every
// pollEvery) until the test ends or stop is called, and fails the test if
// Run does not return after cancellation.
func (o *outbound) startWorker(t *testing.T, maxAttempts int) (stop func()) {
	t.Helper()
	return o.runWorker(t, o.store, insecure.Transport(), delivery.WorkerConfig{
		UserAgent:   "Plaza-test",
		MaxAttempts: maxAttempts,
		PollEvery:   pollEvery,
		Timeout:     5 * time.Second,
	})
}

func (o *outbound) runWorker(t *testing.T, store delivery.Store, transport http.RoundTripper, cfg delivery.WorkerConfig) (stop func()) {
	t.Helper()
	w := delivery.NewWorker(store, o.ids, transport, cfg, zap.NewNop())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = w.Run(ctx, 4)
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Error("Worker.Run did not return after cancellation")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// only returns the queue's single delivery.
func (o *outbound) only(t *testing.T) repo.DeliveryRow {
	t.Helper()
	rows := o.store.Deliveries()
	if len(rows) != 1 {
		t.Fatalf("queue holds %d deliveries, want 1", len(rows))
	}
	return rows[0]
}

func (o *outbound) statusIs(want repo.DeliveryStatus) func() bool {
	return func() bool {
		rows := o.store.Deliveries()
		return len(rows) == 1 && rows[0].Status == want
	}
}

// settleFor lets the worker poll many more times, so that a delivery which
// would wrongly be claimed again has every chance to be.
func settleFor() { time.Sleep(50 * pollEvery) }

// The whole outbound path: a PostCreated event ends as one signed POST of
// the Create activity in the follower's inbox.
func TestPostIsDeliveredSignedToFollowerInbox(t *testing.T) {
	o := newOutbound(t)
	inbox := newRemoteInbox(t, always(http.StatusAccepted))
	o.follow("https://remote.example/users/c", inbox.URL, "")
	o.enqueue(t, postCreated("public"))
	o.startWorker(t, 8)

	eventually(t, "delivery to succeed", o.statusIs(repo.DeliverySuccess))

	row := o.only(t)
	if row.Attempts != 1 || row.HTTPStatus != http.StatusAccepted || row.Error != "" {
		t.Errorf("delivery = %d attempts, HTTP %d, error %q", row.Attempts, row.HTTPStatus, row.Error)
	}
	got := inbox.received()
	if len(got) != 1 {
		t.Fatalf("inbox received %d POSTs, want 1", len(got))
	}
	post := got[0]
	if ct := post.header.Get("Content-Type"); ct != apub.ContentTypeAS {
		t.Errorf("Content-Type = %q", ct)
	}
	if string(post.body) != string(row.Body) {
		t.Errorf("POSTed body differs from the queued activity")
	}

	// The remote verifies the signature against the author's published key,
	// found by the key id the request names.
	req := httptest.NewRequest(http.MethodPost, "http://"+post.host+post.path, nil)
	req.Header = post.header
	err := httpsig.Verify(req, post.body, func(keyID string) (string, error) {
		if want := o.ids.KeyID(author); keyID != want {
			t.Errorf("signed as key %q, want %q", keyID, want)
		}
		return fedtest.PublicPEM(t, fedtest.Key(t, 0)), nil
	}, httpsig.VerifyOptions{RequireDigest: true})
	if err != nil {
		t.Errorf("remote cannot verify the delivery: %v", err)
	}
}

// Defect: claiming did not lease the delivery, so every poll during a slow
// POST claimed and POSTed it again, burning its attempts.
func TestInFlightDeliveryIsNotClaimedAgain(t *testing.T) {
	o := newOutbound(t)
	release := make(chan struct{})
	inbox := newRemoteInbox(t, func(int) int {
		<-release // a slow remote: the POST stays in flight
		return http.StatusAccepted
	})
	o.follow("https://remote.example/users/c", inbox.URL, "")
	o.enqueue(t, postCreated("public"))
	o.startWorker(t, 8)

	eventually(t, "the POST to reach the inbox", func() bool { return len(inbox.received()) >= 1 })
	settleFor()
	close(release)
	eventually(t, "delivery to succeed", o.statusIs(repo.DeliverySuccess))

	if n := len(inbox.received()); n != 1 {
		t.Errorf("inbox received %d POSTs while one was in flight, want 1", n)
	}
	if a := o.only(t).Attempts; a != 1 {
		t.Errorf("delivery used %d attempts, want 1", a)
	}
}

// Defect: a permanent client error was written back as "retry now" and only
// became terminal when the attempts ran out, so a dead inbox was POSTed to on
// every poll.
func TestPermanentClientErrorIsDroppedAfterOneAttempt(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusGone, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			o := newOutbound(t)
			inbox := newRemoteInbox(t, always(status))
			o.follow("https://remote.example/users/c", inbox.URL, "")
			o.enqueue(t, postCreated("public"))
			o.startWorker(t, 8)

			eventually(t, "delivery to be dropped", o.statusIs(repo.DeliveryDropped))
			settleFor()
			o.clock.Advance(48 * time.Hour) // nor does it come back later
			settleFor()

			row := o.only(t)
			if row.Status != repo.DeliveryDropped || row.Attempts != 1 || row.HTTPStatus != status {
				t.Errorf("delivery = %s after %d attempts, HTTP %d", row.Status, row.Attempts, row.HTTPStatus)
			}
			if n := len(inbox.received()); n != 1 {
				t.Errorf("inbox received %d POSTs, want 1", n)
			}
		})
	}
}

// A retryable failure waits out the documented backoff (30s after the first
// attempt, not 2m) and is then delivered.
func TestRetryableFailureIsRetriedAfterBackoff(t *testing.T) {
	o := newOutbound(t)
	inbox := newRemoteInbox(t, func(n int) int {
		if n == 1 {
			return http.StatusServiceUnavailable
		}
		return http.StatusAccepted
	})
	o.follow("https://remote.example/users/c", inbox.URL, "")
	o.enqueue(t, postCreated("public"))
	o.startWorker(t, 8)

	eventually(t, "the first attempt to be settled", func() bool {
		rows := o.store.Deliveries()
		return rows[0].Attempts == 1 && rows[0].HTTPStatus == http.StatusServiceUnavailable
	})
	row := o.only(t)
	if row.Status != repo.DeliveryPending {
		t.Fatalf("delivery is %s after a 503, want pending", row.Status)
	}
	if wait := row.NextRetryAt.Sub(o.clock.Now()); wait != 30*time.Second {
		t.Errorf("first retry is due in %v, want 30s", wait)
	}

	o.clock.Advance(29 * time.Second)
	settleFor()
	if n := len(inbox.received()); n != 1 {
		t.Fatalf("inbox received %d POSTs before the backoff elapsed, want 1", n)
	}

	o.clock.Advance(time.Second)
	eventually(t, "the retry to succeed", o.statusIs(repo.DeliverySuccess))
	row = o.only(t)
	if row.Attempts != 2 || row.Error != "" {
		t.Errorf("delivery = %d attempts, error %q; want 2 and none", row.Attempts, row.Error)
	}
}

func TestDeliveryFailsWhenAttemptsRunOut(t *testing.T) {
	o := newOutbound(t)
	inbox := newRemoteInbox(t, always(http.StatusBadGateway))
	o.follow("https://remote.example/users/c", inbox.URL, "")
	o.enqueue(t, postCreated("public"))
	o.startWorker(t, 3)

	for attempt := int32(1); attempt < 3; attempt++ {
		// Settled, not merely claimed: the retry is scheduled by its
		// backoff, which no lease equals.
		eventually(t, "an attempt to be settled", func() bool {
			row := o.store.Deliveries()[0]
			return row.Attempts == attempt && row.NextRetryAt.Sub(o.clock.Now()) == delivery.Backoff(attempt)
		})
		o.clock.Advance(delivery.Backoff(attempt))
	}
	eventually(t, "delivery to fail", o.statusIs(repo.DeliveryFailed))
	o.clock.Advance(48 * time.Hour)
	settleFor()

	if n := len(inbox.received()); n != 3 {
		t.Errorf("inbox received %d POSTs, want 3 (the attempt limit)", n)
	}
	if row := o.only(t); row.Attempts != 3 || row.Error == "" {
		t.Errorf("delivery = %d attempts, error %q", row.Attempts, row.Error)
	}
}

// A redirect must not be followed: net/http would turn the POST into a GET,
// and a 200 for that GET is not a delivery.
func TestRedirectIsNotFollowedNorCountedAsDelivered(t *testing.T) {
	o := newOutbound(t)
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		elsewhere.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(other.Close)
	moved := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusMovedPermanently))
	t.Cleanup(moved.Close)
	o.follow("https://remote.example/users/c", moved.URL+"/inbox", "")
	o.enqueue(t, postCreated("public"))
	o.startWorker(t, 8)

	eventually(t, "the attempt to be settled", func() bool { return o.store.Deliveries()[0].HTTPStatus != 0 })

	row := o.only(t)
	if row.Status != repo.DeliveryPending || row.HTTPStatus != http.StatusMovedPermanently {
		t.Errorf("delivery = %s, HTTP %d; want pending, 301", row.Status, row.HTTPStatus)
	}
	if n := elsewhere.Load(); n != 0 {
		t.Errorf("redirect target received %d requests, want 0", n)
	}
}

// A delivery whose actor is not one of ours cannot be signed. It must not be
// sent unsigned, and it must not spin.
func TestDeliveryForUnknownActorIsNotSent(t *testing.T) {
	cases := map[string]string{
		"remote actor":      "https://elsewhere.example/users/kenny",
		"empty actor":       "",
		"unknown local":     "https://plaza.test/users/nobody",
		"not an actor path": "https://plaza.test/posts/1",
	}
	for name, actorURI := range cases {
		t.Run(name, func(t *testing.T) {
			o := newOutbound(t)
			inbox := newRemoteInbox(t, always(http.StatusAccepted))
			err := o.store.EnqueueDelivery(context.Background(), repo.Delivery{
				ActivityID: "https://plaza.test/posts/x/activity", ActivityType: "Create",
				ActorURI: actorURI, TargetInbox: inbox.URL, Body: []byte(`{}`),
			})
			if err != nil {
				t.Fatal(err)
			}
			o.startWorker(t, 8)

			eventually(t, "the attempt to be settled", func() bool { return o.store.Deliveries()[0].Error != "" })
			settleFor()

			row := o.only(t)
			if row.Status != repo.DeliveryPending || row.Attempts != 1 {
				t.Errorf("delivery = %s after %d attempts; want pending (backing off) after 1", row.Status, row.Attempts)
			}
			if n := len(inbox.received()); n != 0 {
				t.Errorf("inbox received %d POSTs, want 0", n)
			}
		})
	}
}

// Defect: Run returned on cancellation while deliveries were still in
// flight, so shutdown closed the store under them.
func TestRunWaitsForInFlightDeliveries(t *testing.T) {
	o := newOutbound(t)
	release := make(chan struct{})
	inbox := newRemoteInbox(t, func(int) int {
		<-release
		return http.StatusAccepted
	})
	o.follow("https://remote.example/users/c", inbox.URL, "")
	o.enqueue(t, postCreated("public"))

	w := delivery.NewWorker(o.store, o.ids, insecure.Transport(), delivery.WorkerConfig{
		MaxAttempts: 8, PollEvery: pollEvery, Timeout: 5 * time.Second,
	}, zap.NewNop())
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	go func() { returned <- w.Run(ctx, 4) }()

	eventually(t, "the POST to reach the inbox", func() bool { return len(inbox.received()) == 1 })
	cancel()

	select {
	case <-returned:
		close(release)
		t.Fatal("Run returned while a delivery was still in flight")
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-returned:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the in-flight delivery finished")
	}
	// By the time Run returns the attempt has been settled, not abandoned.
	if row := o.only(t); row.Status != repo.DeliverySuccess || row.Attempts != 1 {
		t.Errorf("delivery = %s after %d attempts; want success after 1", row.Status, row.Attempts)
	}
}

// The worker never runs more deliveries at once than it was told to, and
// does not claim (and so start the lease of) deliveries it cannot start.
func TestWorkerClaimsOnlyWhatItCanStart(t *testing.T) {
	o := newOutbound(t)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	inbox := newRemoteInbox(t, func(int) int {
		<-release
		return http.StatusAccepted
	})
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		o.follow("https://remote.example/users/"+name, inbox.URL+"/"+name, "")
	}
	o.enqueue(t, postCreated("public"))
	o.startWorker(t, 8) // runs 4 at a time

	eventually(t, "four POSTs to be in flight", func() bool { return len(inbox.received()) == 4 })
	settleFor()

	if n := len(inbox.received()); n != 4 {
		t.Errorf("%d POSTs in flight, want 4", n)
	}
	claimed := 0
	for _, row := range o.store.Deliveries() {
		if row.Attempts > 0 {
			claimed++
		}
	}
	if claimed != 4 {
		t.Errorf("%d deliveries claimed with 4 slots, want 4", claimed)
	}

	unblock()
	eventually(t, "all six to be delivered", func() bool {
		for _, row := range o.store.Deliveries() {
			if row.Status != repo.DeliverySuccess {
				return false
			}
		}
		return true
	})
}

// claimCounter is the in-memory store counting how often the queue is asked
// for work.
type claimCounter struct {
	*repo.Memory
	claims atomic.Int32
}

func (s *claimCounter) ClaimDeliveries(ctx context.Context, limit int, lease time.Duration) ([]repo.Delivery, error) {
	s.claims.Add(1)
	return s.Memory.ClaimDeliveries(ctx, limit, lease)
}

func (o *outbound) allDelivered() bool {
	for _, row := range o.store.Deliveries() {
		if row.Status != repo.DeliverySuccess {
			return false
		}
	}
	return true
}

// Defect: the worker claimed one batch per tick and then always waited for
// the next tick, capping throughput at parallel/PollEvery however fast the
// remotes answered (8 deliveries a second with the defaults).
//
// Here the poll interval is an hour, so the ticker never fires during the
// test: a backlog can only be drained by claiming again as slots free up.
func TestBacklogIsDrainedWithoutWaitingForThePollInterval(t *testing.T) {
	o := newOutbound(t)
	inbox := newRemoteInbox(t, always(http.StatusAccepted))
	const n = 40 // ten times what runs at once
	for i := 0; i < n; i++ {
		o.follow(fmt.Sprintf("https://remote.example/users/%d", i), fmt.Sprintf("%s/%d", inbox.URL, i), "")
	}
	o.enqueue(t, postCreated("public"))
	store := &claimCounter{Memory: o.store}
	o.runWorker(t, store, insecure.Transport(), delivery.WorkerConfig{
		MaxAttempts: 8, PollEvery: time.Hour, Timeout: 5 * time.Second,
	})

	eventually(t, "the whole backlog to be delivered", o.allDelivered)

	if got := len(inbox.received()); got != n {
		t.Errorf("inbox received %d POSTs, want %d", got, n)
	}
	// Once the queue is empty the worker goes back to waiting for the
	// ticker: it does not keep asking.
	drained := store.claims.Load()
	settleFor()
	if again := store.claims.Load(); again != drained {
		t.Errorf("an idle worker claimed %d more times within a poll interval", again-drained)
	}
	// At most one claim per finished delivery, plus the first.
	if drained > n+1 {
		t.Errorf("%d claims to deliver %d rows", drained, n)
	}
}

// An idle worker keeps polling, and that poll is what finds work that turns
// up later: nothing else wakes it.
func TestIdleQueueIsPolled(t *testing.T) {
	o := newOutbound(t)
	store := &claimCounter{Memory: o.store}
	o.runWorker(t, store, insecure.Transport(), delivery.WorkerConfig{
		MaxAttempts: 8, PollEvery: pollEvery, Timeout: 5 * time.Second,
	})
	eventually(t, "the idle queue to be polled repeatedly", func() bool { return store.claims.Load() >= 4 })

	inbox := newRemoteInbox(t, always(http.StatusAccepted))
	o.follow("https://remote.example/users/c", inbox.URL, "")
	o.enqueue(t, postCreated("public"))

	eventually(t, "a delivery queued while idle to be delivered", o.statusIs(repo.DeliverySuccess))
}

// The queue is looked at once at start, without waiting a poll interval.
// And a claim that did not fill the free slots found everything there was:
// the worker does not ask again when those deliveries finish, it waits for
// the next poll.
func TestShortQueueIsClaimedOnceAtStart(t *testing.T) {
	o := newOutbound(t)
	inbox := newRemoteInbox(t, always(http.StatusAccepted))
	o.follow("https://remote.example/users/a", inbox.URL+"/a", "")
	o.follow("https://remote.example/users/b", inbox.URL+"/b", "")
	o.enqueue(t, postCreated("public"))
	store := &claimCounter{Memory: o.store}
	o.runWorker(t, store, insecure.Transport(), delivery.WorkerConfig{
		MaxAttempts: 8, PollEvery: time.Hour, Timeout: 5 * time.Second, // the ticker never fires
	})

	eventually(t, "both deliveries to succeed", o.allDelivered)
	settleFor()

	if n := store.claims.Load(); n != 1 {
		t.Errorf("the queue was asked %d times for 2 deliveries that fit one claim, want 1", n)
	}
}

// A remote that accepts the connection and never answers must not hold a
// slot (and the delivery's lease) for ever: the attempt ends after
// WorkerConfig.Timeout and is settled as a retryable failure.
func TestSilentRemoteIsGivenUpOnAfterTheTimeout(t *testing.T) {
	o := newOutbound(t)
	var hits atomic.Int32
	testOver := make(chan struct{})
	silent := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		// Take the request in, then never answer. (The server only notices
		// the client giving up once the body has been read.)
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-testOver: // lets Close return if the client never gave up
		}
	}))
	t.Cleanup(silent.Close)
	t.Cleanup(func() { close(testOver) })
	o.follow("https://remote.example/users/c", silent.URL+"/inbox", "")
	o.enqueue(t, postCreated("public"))
	o.runWorker(t, o.store, insecure.Transport(), delivery.WorkerConfig{
		MaxAttempts: 8, PollEvery: pollEvery, Timeout: 100 * time.Millisecond,
	})

	eventually(t, "the attempt to be settled", func() bool { return o.store.Deliveries()[0].Error != "" })

	row := o.only(t)
	if row.Status != repo.DeliveryPending || row.Attempts != 1 || row.HTTPStatus != 0 {
		t.Errorf("delivery = %s after %d attempts, HTTP %d; want pending (to retry) after 1, no status",
			row.Status, row.Attempts, row.HTTPStatus)
	}
	if wait := row.NextRetryAt.Sub(o.clock.Now()); wait != delivery.Backoff(1) {
		t.Errorf("retry due in %v, want the first backoff", wait)
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("the remote was contacted %d times, want 1", n)
	}
}

// A remote that answers 2xx and then streams a body without end must not
// hold the attempt either: the answer is in the status line, and only a
// bounded part of the body is read.
func TestEndlessResponseBodyDoesNotHoldTheAttempt(t *testing.T) {
	o := newOutbound(t)
	endless := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		chunk := make([]byte, 32<<10)
		for r.Context().Err() == nil {
			if _, err := w.Write(chunk); err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	t.Cleanup(endless.Close)
	o.follow("https://remote.example/users/c", endless.URL+"/inbox", "")
	o.enqueue(t, postCreated("public"))
	// The attempt timeout is far beyond this test's patience (5s): success
	// here means the body was abandoned, not that the timeout cut it off.
	o.runWorker(t, o.store, insecure.Transport(), delivery.WorkerConfig{
		MaxAttempts: 8, PollEvery: pollEvery, Timeout: 30 * time.Second,
	})

	eventually(t, "the delivery to succeed", o.statusIs(repo.DeliverySuccess))

	if row := o.only(t); row.Attempts != 1 || row.HTTPStatus != http.StatusAccepted {
		t.Errorf("delivery = %d attempts, HTTP %d", row.Attempts, row.HTTPStatus)
	}
}

// The target inbox is a URL a remote server chose. With the production
// transport the worker does not connect to an address inside our own
// network, whatever is in the queue.
func TestStrictTransportKeepsDeliveriesOffOurNetwork(t *testing.T) {
	o := newOutbound(t)
	inbox := newRemoteInbox(t, always(http.StatusAccepted)) // on 127.0.0.1
	err := o.store.EnqueueDelivery(context.Background(), repo.Delivery{
		ActivityID: postURI + "/activity", ActivityType: "Create",
		ActorURI: o.ids.ActorURI(author), TargetInbox: inbox.URL, Body: []byte(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	o.runWorker(t, o.store, (egress.Policy{}).Transport(), delivery.WorkerConfig{
		MaxAttempts: 8, PollEvery: pollEvery, Timeout: 5 * time.Second,
	})

	eventually(t, "the attempt to be settled", func() bool { return o.store.Deliveries()[0].Error != "" })
	settleFor()

	row := o.only(t)
	if row.Status != repo.DeliveryPending || row.Attempts != 1 || row.HTTPStatus != 0 {
		t.Errorf("delivery = %s after %d attempts, HTTP %d; want a failed attempt without a response",
			row.Status, row.Attempts, row.HTTPStatus)
	}
	if n := len(inbox.received()); n != 0 {
		t.Errorf("%d POSTs reached a loopback inbox through the strict transport", n)
	}
}
