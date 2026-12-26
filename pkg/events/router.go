package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

// Disposition is what a consumer tells JetStream about a delivered message.
type Disposition int

const (
	// Ack: handled (or nobody handles this subject); do not redeliver.
	Ack Disposition = iota
	// Retry: the handler failed; redeliver after a backoff, up to the
	// consumer's MaxDeliver.
	Retry
	// Drop: the payload cannot be decoded; redelivering it can never succeed.
	Drop
)

func (d Disposition) String() string {
	switch d {
	case Ack:
		return "ack"
	case Retry:
		return "retry"
	case Drop:
		return "drop"
	default:
		return fmt.Sprintf("disposition(%d)", int(d))
	}
}

// Router turns delivered messages into typed events and runs the handler
// registered for them. It owns the consumer policy: what is acked, what is
// retried, what is dropped, and how the consumer shuts down.
type Router struct {
	log      *zap.Logger
	handlers map[string]func(ctx context.Context, data []byte) error
}

func NewRouter(log *zap.Logger) *Router {
	return &Router{log: log, handlers: make(map[string]func(context.Context, []byte) error)}
}

// Handle registers h for the event type E. The subject is taken from the
// catalog, so a handler cannot be wired to the wrong payload:
//
//	events.Handle(r, func(ctx context.Context, e events.PostCreated) error { ... })
//
// A handler returning an error asks for redelivery. Registering a second
// handler for the same event replaces the first.
func Handle[E any, PE interface {
	*E
	Event
}](r *Router, h func(ctx context.Context, evt E) error) {
	subject := PE(new(E)).Subject()
	r.handlers[subject] = func(ctx context.Context, data []byte) error {
		var evt E
		if err := json.Unmarshal(data, &evt); err != nil {
			return &decodeError{subject: subject, err: err}
		}
		return h(ctx, evt)
	}
}

type decodeError struct {
	subject string
	err     error
}

func (e *decodeError) Error() string { return "decode " + e.subject + ": " + e.err.Error() }
func (e *decodeError) Unwrap() error { return e.err }

// Subjects returns the subjects this router handles, sorted.
func (r *Router) Subjects() []string {
	out := make([]string, 0, len(r.handlers))
	for s := range r.handlers {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// Dispatch decodes one message and runs its handler, returning what to tell
// the broker. It is the whole consumer policy, independent of JetStream.
func (r *Router) Dispatch(ctx context.Context, subject string, data []byte) Disposition {
	h, ok := r.handlers[subject]
	if !ok {
		r.log.Debug("no handler for subject", zap.String("subject", subject))
		return Ack
	}
	err := h(ctx, data)
	if err == nil {
		return Ack
	}
	var de *decodeError
	if errors.As(err, &de) {
		r.log.Error("undecodable event dropped", zap.String("subject", subject), zap.Error(err))
		return Drop
	}
	if ctx.Err() != nil {
		// The consumer is stopping and took the handler down with it.
		r.log.Info("event handler interrupted", zap.String("subject", subject), zap.Error(err))
		return Retry
	}
	r.log.Error("event handler failed", zap.String("subject", subject), zap.Error(err))
	return Retry
}

// Subscription identifies a durable JetStream consumer.
type Subscription struct {
	Durable     string // one per consuming service; progress survives restarts
	Description string
}

var errMixedStreams = errors.New("events: handlers span more than one stream")

// maxDeliver is how many times a message is handed to a handler before the
// consumer gives up on it.
const maxDeliver = 5

// retryDelays[n-1] is how long a message waits after its n-th failed delivery.
// Redelivering at once would spend every attempt within milliseconds, while
// whatever made the handler fail (a neighbour restarting, a database
// failover) is still going on. Together the delays ride out about two and a
// half minutes.
var retryDelays = [maxDeliver - 1]time.Duration{time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute}

// interruptedRedelivery is how soon a message whose handler was cut short by
// shutdown is delivered again.
const interruptedRedelivery = time.Second

// retryDelay returns the wait before redelivering a message that has now been
// delivered the given number of times.
func retryDelay(delivered uint64) time.Duration {
	if delivered < 1 {
		delivered = 1
	}
	if delivered > uint64(len(retryDelays)) {
		delivered = uint64(len(retryDelays))
	}
	return retryDelays[delivered-1]
}

// Run consumes the router's subjects through the durable consumer sub until
// ctx is cancelled, then returns nil. Only the subjects that have a handler
// are subscribed to. All of them must live in the same stream.
func (r *Router) Run(ctx context.Context, js jetstream.JetStream, sub Subscription) error {
	subjects := r.Subjects()
	if len(subjects) == 0 {
		return errors.New("events: router has no handlers")
	}
	streamName := streamOf(subjects[0])
	for _, s := range subjects {
		if streamOf(s) != streamName {
			return errMixedStreams
		}
	}
	if streamName == "" {
		return fmt.Errorf("events: no stream carries %q", subjects[0])
	}

	stream, err := js.Stream(ctx, streamName)
	if err != nil {
		return fmt.Errorf("get stream %s: %w", streamName, err)
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:        sub.Durable,
		Description:    sub.Description,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        30 * time.Second,
		MaxDeliver:     maxDeliver,
		FilterSubjects: subjects,
		ReplayPolicy:   jetstream.ReplayInstantPolicy,
	})
	if err != nil {
		return fmt.Errorf("create consumer %s: %w", sub.Durable, err)
	}
	iter, err := cons.Messages(jetstream.PullMaxMessages(64), jetstream.PullExpiry(5*time.Second))
	if err != nil {
		return fmt.Errorf("pull %s: %w", sub.Durable, err)
	}
	// Next blocks and does not take a context, so cancellation has to close
	// the iterator to unblock it. Without this an idle consumer never exits.
	stop := context.AfterFunc(ctx, iter.Stop)
	defer stop()
	defer iter.Stop()

	r.log.Info("event consumer started",
		zap.String("durable", sub.Durable),
		zap.Strings("subjects", subjects),
	)
	for {
		msg, err := iter.Next()
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) || ctx.Err() != nil {
				return nil
			}
			r.log.Error("next message", zap.String("durable", sub.Durable), zap.Error(err))
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second): // don't spin while the connection is down
			}
			continue
		}
		var ackErr error
		switch r.Dispatch(ctx, msg.Subject(), msg.Data()) {
		case Ack:
			ackErr = msg.Ack()
		case Retry:
			delivered := uint64(1)
			if meta, err := msg.Metadata(); err == nil {
				delivered = meta.NumDelivered
			}
			switch {
			case ctx.Err() != nil:
				// Interrupted by shutdown, not failed: the next consumer
				// should get the message soon, whatever its delivery count.
				// Not at once, though: this consumer's own pull may still
				// be open, and a message redelivered into it would be
				// thrown away and wait out the whole ack timeout.
				ackErr = msg.NakWithDelay(interruptedRedelivery)
			case delivered >= maxDeliver:
				// The broker will not deliver it again. Nothing else
				// records that an event was lost, so say it here.
				r.log.Error("event given up after its last delivery failed",
					zap.String("durable", sub.Durable),
					zap.String("subject", msg.Subject()),
					zap.Uint64("deliveries", delivered),
				)
				ackErr = msg.Nak()
			default:
				ackErr = msg.NakWithDelay(retryDelay(delivered))
			}
		case Drop:
			ackErr = msg.Term()
		}
		if ackErr != nil {
			r.log.Warn("ack message", zap.String("subject", msg.Subject()), zap.Error(ackErr))
		}
	}
}
