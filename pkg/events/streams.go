package events

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// JetStream stream names (SDD §8.2).
const (
	StreamEvents     = "PLAZA_EVENTS"
	StreamFederation = "PLAZA_FEDERATION"
)

const duplicateWindow = 2 * time.Minute

// streams is the one declaration of Plaza's JetStream topology. Every service
// applies exactly this, so no service can overwrite another's settings on
// startup.
//
// Replicas is 1 because dev runs a single NATS node; the SDD's production
// target is 3.
//
// Duplicates is the window in which the broker drops a message whose id it
// has already stored. Publish and the outbox relay rely on it to make their
// retries harmless, so it is stated here rather than left to the broker's
// default, which is the same two minutes.
var streams = []jetstream.StreamConfig{
	{
		Name:        StreamEvents,
		Description: "Plaza domain events (post.*, social.*)",
		Subjects:    []string{"post.>", "social.>"},
		Retention:   jetstream.LimitsPolicy,
		Storage:     jetstream.FileStorage,
		MaxAge:      7 * 24 * time.Hour,
		MaxBytes:    10 * 1024 * 1024 * 1024,
		Duplicates:  duplicateWindow,
		Replicas:    1,
	},
	{
		Name:        StreamFederation,
		Description: "Federation inbox events (work queue)",
		Subjects:    []string{"federation.>"},
		Retention:   jetstream.WorkQueuePolicy,
		Storage:     jetstream.FileStorage,
		MaxAge:      24 * time.Hour,
		Duplicates:  duplicateWindow,
		Replicas:    1,
	},
}

// EnsureStreams creates the Plaza streams, or brings existing ones in line
// with the declaration. Idempotent; every service calls it at startup.
func EnsureStreams(ctx context.Context, js jetstream.JetStream) error {
	for _, cfg := range streams {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("ensure stream %q: %w", cfg.Name, err)
		}
	}
	return nil
}

// streamOf returns the stream that carries subject, or "" if none does.
func streamOf(subject string) string {
	for _, cfg := range streams {
		for _, pattern := range cfg.Subjects {
			if prefix, ok := strings.CutSuffix(pattern, ">"); ok && strings.HasPrefix(subject, prefix) {
				return cfg.Name
			}
		}
	}
	return ""
}

// Publish sends evt straight to JetStream and waits for the server to store
// it. Use it only when there is no domain write to commit with the event;
// otherwise use Emit, which cannot lose the event relative to the write.
//
// Publish fills in the event's envelope. The event id doubles as the JetStream
// message id, so retrying the same event value is deduplicated.
func Publish(ctx context.Context, js jetstream.JetStream, evt Event) error {
	stamp(evt, time.Now())
	body, err := marshal(evt)
	if err != nil {
		return err
	}
	if _, err := js.Publish(ctx, evt.Subject(), body, jetstream.WithMsgID(evt.envelope().EventID)); err != nil {
		return fmt.Errorf("publish %s: %w", evt.Subject(), err)
	}
	return nil
}
