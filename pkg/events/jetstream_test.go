package events

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

// startJetStream runs an in-process NATS server with JetStream enabled and
// returns a client for it. It is the local stand-in for the real broker.
func startJetStream(t *testing.T) jetstream.JetStream {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host:      "127.0.0.1",
		Port:      -1, // pick a free port
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	})
	if err != nil {
		t.Fatalf("new nats server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats server did not become ready")
	}
	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		nc.Close()
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	return js
}

// runRouter starts r.Run in the background and returns a function that stops
// it and reports how Run ended.
func runRouter(t *testing.T, r *Router, js jetstream.JetStream, durable string) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, js, Subscription{Durable: durable}) }()
	var once sync.Once
	var runErr error
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case runErr = <-done:
			case <-time.After(5 * time.Second):
				runErr = errors.New("Run did not return within 5s of cancellation")
			}
		})
		return runErr
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestEnsureStreams_DeclaresBothStreamsAndIsIdempotent(t *testing.T) {
	js := startJetStream(t)
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		if err := EnsureStreams(ctx, js); err != nil {
			t.Fatalf("EnsureStreams call %d: %v", i+1, err)
		}
	}

	ev, err := js.Stream(ctx, StreamEvents)
	if err != nil {
		t.Fatalf("lookup %s: %v", StreamEvents, err)
	}
	cfg := ev.CachedInfo().Config
	if cfg.Retention != jetstream.LimitsPolicy || cfg.MaxAge != 7*24*time.Hour || cfg.MaxBytes != 10<<30 {
		t.Errorf("%s config = %+v", StreamEvents, cfg)
	}
	// Publish and the relay count on this window to make retries harmless.
	if cfg.Duplicates != 2*time.Minute {
		t.Errorf("%s duplicate window = %v, want 2m", StreamEvents, cfg.Duplicates)
	}
	fed, err := js.Stream(ctx, StreamFederation)
	if err != nil {
		t.Fatalf("lookup %s: %v", StreamFederation, err)
	}
	if got := fed.CachedInfo().Config.Retention; got != jetstream.WorkQueuePolicy {
		t.Errorf("%s retention = %v, want work queue", StreamFederation, got)
	}
}

func TestPublishThenRun_DeliversTypedEventToHandler(t *testing.T) {
	js := startJetStream(t)
	ctx := context.Background()
	if err := EnsureStreams(ctx, js); err != nil {
		t.Fatal(err)
	}

	got := make(chan PostCreated, 1)
	r := NewRouter(zap.NewNop())
	Handle(r, func(_ context.Context, e PostCreated) error {
		got <- e
		return nil
	})
	runRouter(t, r, js, "test-typed")

	evt := &PostCreated{Post: Post{ID: 42, ActorKind: "local", ActorID: 9, Visibility: "public"}}
	if err := Publish(ctx, js, evt); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case e := <-got:
		if e.Post.ID != 42 || e.Post.ActorID != 9 {
			t.Errorf("handler got %+v", e.Post)
		}
		if e.EventID == "" || e.EventID != evt.EventID || e.SchemaVersion != "1.0" || e.OccurredAt.IsZero() {
			t.Errorf("envelope = %+v, want it stamped by Publish (id %q)", e.Envelope, evt.EventID)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("handler never received the event")
	}
}

func TestPublish_SameEventTwiceIsStoredOnce(t *testing.T) {
	js := startJetStream(t)
	ctx := context.Background()
	if err := EnsureStreams(ctx, js); err != nil {
		t.Fatal(err)
	}

	evt := &Unfollowed{FollowerID: 1, FolloweeKind: "local", FolloweeID: 2}
	for i := 0; i < 2; i++ {
		if err := Publish(ctx, js, evt); err != nil {
			t.Fatalf("Publish %d: %v", i+1, err)
		}
	}

	stream, err := js.Stream(ctx, StreamEvents)
	if err != nil {
		t.Fatal(err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 1 {
		t.Errorf("stream holds %d messages, want 1: a retried publish must be deduplicated", info.State.Msgs)
	}
}

func TestRun_FailedHandlerIsRedeliveredUntilItSucceeds(t *testing.T) {
	js := startJetStream(t)
	ctx := context.Background()
	if err := EnsureStreams(ctx, js); err != nil {
		t.Fatal(err)
	}

	var attempts atomic.Int32
	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, Followed) error {
		if attempts.Add(1) == 1 {
			return errors.New("transient failure")
		}
		return nil
	})
	runRouter(t, r, js, "test-retry")

	if err := Publish(ctx, js, &Followed{FollowerID: 1, FolloweeID: 2}); err != nil {
		t.Fatal(err)
	}

	waitFor(t, "the event to be redelivered", func() bool { return attempts.Load() >= 2 })
	waitForSettled(t, js, StreamEvents, "test-retry")
	if got := attempts.Load(); got != 2 {
		t.Errorf("handler ran %d times, want 2 (one failure, one success)", got)
	}
}

func TestRun_PoisonMessageIsTerminatedAndLaterEventsStillFlow(t *testing.T) {
	js := startJetStream(t)
	ctx := context.Background()
	if err := EnsureStreams(ctx, js); err != nil {
		t.Fatal(err)
	}

	var handled atomic.Int32
	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, PostCreated) error {
		handled.Add(1)
		return nil
	})
	runRouter(t, r, js, "test-poison")

	if _, err := js.Publish(ctx, SubjectPostCreated, []byte(`{"post": 12`)); err != nil {
		t.Fatal(err)
	}
	if err := Publish(ctx, js, &PostCreated{Post: Post{ID: 1}}); err != nil {
		t.Fatal(err)
	}

	waitFor(t, "the valid event to be handled", func() bool { return handled.Load() == 1 })
	waitForSettled(t, js, StreamEvents, "test-poison")
	if got := handled.Load(); got != 1 {
		t.Errorf("handler ran %d times, want 1: the poison message must not reach it", got)
	}
}

func TestRun_SubscribesOnlyToHandledSubjects(t *testing.T) {
	js := startJetStream(t)
	ctx := context.Background()
	if err := EnsureStreams(ctx, js); err != nil {
		t.Fatal(err)
	}

	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, PostCreated) error { return nil })
	runRouter(t, r, js, "test-filter")

	var filters []string
	var cfg jetstream.ConsumerConfig
	waitFor(t, "the durable consumer to exist", func() bool {
		cons, err := js.Consumer(ctx, StreamEvents, "test-filter")
		if err != nil {
			return false
		}
		cfg = cons.CachedInfo().Config
		filters = cfg.FilterSubjects
		if cfg.FilterSubject != "" {
			filters = append(filters, cfg.FilterSubject)
		}
		return true
	})
	if len(filters) != 1 || filters[0] != SubjectPostCreated {
		t.Errorf("consumer filters = %v, want only %s", filters, SubjectPostCreated)
	}
	// SDD §8.2: explicit acks, 30s to answer, five deliveries.
	if cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.AckWait != 30*time.Second || cfg.MaxDeliver != 5 {
		t.Errorf("consumer policy = ack %v, wait %v, max deliver %d; want explicit, 30s, 5",
			cfg.AckPolicy, cfg.AckWait, cfg.MaxDeliver)
	}
}

// A failed delivery is not retried at once: whatever made the handler fail
// would only fail the next four attempts too, within milliseconds.
func TestRun_FailedDeliveryWaitsBeforeTheNextOne(t *testing.T) {
	js := startJetStream(t)
	ctx := context.Background()
	if err := EnsureStreams(ctx, js); err != nil {
		t.Fatal(err)
	}

	var attempts atomic.Int32
	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, Followed) error {
		attempts.Add(1)
		return errors.New("still failing")
	})
	runRouter(t, r, js, "test-backoff")
	if err := Publish(ctx, js, &Followed{FollowerID: 1, FolloweeID: 2}); err != nil {
		t.Fatal(err)
	}

	waitFor(t, "the first delivery", func() bool { return attempts.Load() >= 1 })
	time.Sleep(400 * time.Millisecond) // well inside the first delay of one second
	if got := attempts.Load(); got != 1 {
		t.Errorf("handler ran %d times within 400ms of failing, want 1", got)
	}
}

// An event that cannot be decoded is given up at once: delivering it again
// cannot change what it says.
func TestRun_UndecodableMessageIsDeliveredOnce(t *testing.T) {
	js := startJetStream(t)
	ctx := context.Background()
	if err := EnsureStreams(ctx, js); err != nil {
		t.Fatal(err)
	}

	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, PostCreated) error { return nil })
	decode := r.handlers[SubjectPostCreated]
	var deliveries atomic.Int32
	r.handlers[SubjectPostCreated] = func(ctx context.Context, data []byte) error {
		deliveries.Add(1)
		return decode(ctx, data)
	}
	runRouter(t, r, js, "test-undecodable")

	if _, err := js.Publish(ctx, SubjectPostCreated, []byte(`{"post": 12`)); err != nil {
		t.Fatal(err)
	}

	waitFor(t, "the delivery", func() bool { return deliveries.Load() >= 1 })
	waitForSettled(t, js, StreamEvents, "test-undecodable")
	time.Sleep(200 * time.Millisecond) // a redelivery without delay would be here by now
	if got := deliveries.Load(); got != 1 {
		t.Errorf("the undecodable message was delivered %d times, want 1", got)
	}
}

// A handler cut short by shutdown has not failed. Its message goes back to
// the broker to be delivered again within a second, so the consumer that
// starts next gets it without sitting out a retry delay.
func TestRun_MessageInterruptedByShutdownIsRedeliveredSoon(t *testing.T) {
	saved := retryDelays
	for i := range retryDelays {
		retryDelays[i] = time.Hour // far beyond what this test waits for
	}
	t.Cleanup(func() { retryDelays = saved })

	js := startJetStream(t)
	ctx := context.Background()
	if err := EnsureStreams(ctx, js); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	first := NewRouter(zap.NewNop())
	Handle(first, func(ctx context.Context, _ Followed) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	stop := runRouter(t, first, js, "test-shutdown")
	if err := Publish(ctx, js, &Followed{FollowerID: 1, FolloweeID: 2}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	var handled atomic.Int32
	next := NewRouter(zap.NewNop())
	Handle(next, func(context.Context, Followed) error {
		handled.Add(1)
		return nil
	})
	runRouter(t, next, js, "test-shutdown")

	waitFor(t, "the interrupted event to reach the next consumer", func() bool { return handled.Load() == 1 })
}

func TestRun_ReturnsPromptlyWhenCancelledWhileIdle(t *testing.T) {
	js := startJetStream(t)
	if err := EnsureStreams(context.Background(), js); err != nil {
		t.Fatal(err)
	}

	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, PostCreated) error { return nil })
	stop := runRouter(t, r, js, "test-idle")
	waitFor(t, "the consumer to start", func() bool {
		_, err := js.Consumer(context.Background(), StreamEvents, "test-idle")
		return err == nil
	})
	time.Sleep(100 * time.Millisecond) // let Run block in Next with nothing to read

	start := time.Now()
	if err := stop(); err != nil {
		t.Fatalf("Run after cancellation: %v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("Run took %v to return after cancellation", took)
	}
}

func TestRun_RejectsHandlersFromDifferentStreams(t *testing.T) {
	js := startJetStream(t)
	if err := EnsureStreams(context.Background(), js); err != nil {
		t.Fatal(err)
	}

	r := NewRouter(zap.NewNop())
	Handle(r, func(context.Context, PostCreated) error { return nil })
	Handle(r, func(context.Context, InboxReceived) error { return nil })

	err := r.Run(context.Background(), js, Subscription{Durable: "test-mixed"})
	if !errors.Is(err, errMixedStreams) {
		t.Fatalf("Run = %v, want errMixedStreams", err)
	}
}

func TestRun_RejectsRouterWithoutHandlers(t *testing.T) {
	js := startJetStream(t)
	if err := NewRouter(zap.NewNop()).Run(context.Background(), js, Subscription{Durable: "test-empty"}); err == nil {
		t.Fatal("Run with no handlers returned nil")
	}
}

// waitForSettled waits until the consumer has nothing left pending or
// unacknowledged, i.e. every delivered message got a final disposition.
func waitForSettled(t *testing.T, js jetstream.JetStream, stream, durable string) {
	t.Helper()
	waitFor(t, durable+" to settle", func() bool {
		cons, err := js.Consumer(context.Background(), stream, durable)
		if err != nil {
			return false
		}
		info, err := cons.Info(context.Background())
		if err != nil {
			return false
		}
		return info.NumPending == 0 && info.NumAckPending == 0
	})
}
