// Package natsconsumer wires the timeline use case to the domain events it
// reacts to. Decoding, ack policy and the consumer loop live in pkg/events.
package natsconsumer

import (
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

// Subscription is timeline-svc's durable consumer.
var Subscription = events.Subscription{
	Durable:     "timeline-svc",
	Description: "Drives Redis ZSET fanout for home/user/public timelines",
}

// Register adds the timeline handlers to r.
func Register(r *events.Router, svc *usecase.Service) {
	events.Handle(r, svc.OnPostCreated)
	events.Handle(r, svc.OnFollowed)
}
