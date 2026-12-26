package handler

import (
	"errors"
	"net/http"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/services/federation-svc/internal/inbound"
)

// InboxHandler is the HTTP adapter of the inbound module: it hands the
// request to inbound.Inbox and maps the result to a status code. All
// verification, idempotency and publishing live behind Receive.
//
// Status codes, chosen for how sending servers react to them:
//
//	202  accepted, or a replay of an activity already processed
//	400  not an activity
//	401  not validly signed for this server, or the signer's key could not
//	     be established; senders retry this, which is right when the cause
//	     was the signer's own server being unreachable
//	403  validly signed, but not acceptable and never going to be: the
//	     signer is not the activity's actor, the activity id is not the
//	     signer's server's, or the signer's username@domain is cached under
//	     a different actor URI; senders stop retrying
//	413  body over inbound.MaxBodyBytes
//	503  our store or event bus failed; nothing was recorded, so the
//	     sender's retry is processed as new
type InboxHandler struct {
	inbox *inbound.Inbox
	log   *zap.Logger
}

func NewInboxHandler(inbox *inbound.Inbox, log *zap.Logger) *InboxHandler {
	return &InboxHandler{inbox: inbox, log: log}
}

func (h *InboxHandler) Handle(w http.ResponseWriter, r *http.Request) {
	got, err := h.inbox.Receive(r)
	if err != nil {
		var rej *inbound.Rejection
		if !errors.As(err, &rej) {
			h.log.Error("inbox unavailable", zap.Error(err))
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		h.log.Warn("inbox rejected", zap.Stringer("reason", rej.Reason), zap.Error(rej.Err))
		http.Error(w, rej.Reason.String(), statusOf(rej.Reason))
		return
	}
	h.log.Info("inbox accepted",
		zap.String("type", got.Activity.Type),
		zap.String("activity_id", got.Activity.ID),
		zap.String("actor", got.Activity.Actor),
		zap.Bool("replayed", got.Replayed),
	)
	w.WriteHeader(http.StatusAccepted)
}

func statusOf(reason inbound.Reason) int {
	switch reason {
	case inbound.TooLarge:
		return http.StatusRequestEntityTooLarge
	case inbound.Unauthenticated:
		return http.StatusUnauthorized
	case inbound.Forbidden:
		return http.StatusForbidden
	default:
		return http.StatusBadRequest
	}
}
