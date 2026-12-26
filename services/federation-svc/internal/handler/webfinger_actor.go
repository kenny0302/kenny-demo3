// Package handler serves the ActivityPub HTTP endpoints: WebFinger, Actor
// document, Inbox. WebFinger and Actor are read-only and unauthenticated.
package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// LocalActors is the read of local accounts the Actor and WebFinger
// documents are built from. Adapters: repo.Repo (Postgres) and repo.Memory.
type LocalActors interface {
	// FindLocalActorByUsername returns repo.ErrNotFound for an unknown username.
	FindLocalActorByUsername(ctx context.Context, username string) (repo.LocalActor, error)
}

var (
	_ LocalActors = (*repo.Repo)(nil)
	_ LocalActors = (*repo.Memory)(nil)
)

type ActorHandler struct {
	actors LocalActors
	ids    identity.Local
}

func NewActorHandler(actors LocalActors, ids identity.Local) *ActorHandler {
	return &ActorHandler{actors: actors, ids: ids}
}

// GET /.well-known/webfinger?resource=acct:kenny@plaza.example
func (h *ActorHandler) WebFinger(w http.ResponseWriter, r *http.Request) {
	res := r.URL.Query().Get("resource")
	if res == "" {
		http.Error(w, "missing resource", http.StatusBadRequest)
		return
	}
	user, ok := h.ids.UsernameOfSubject(res)
	if !ok {
		http.Error(w, "unknown resource", http.StatusNotFound)
		return
	}
	if _, err := h.actors.FindLocalActorByUsername(r.Context(), user); err != nil {
		if errors.Is(err, repo.ErrNotFound) {
			http.Error(w, "user not found", http.StatusNotFound)
			return
		}
		http.Error(w, "internal", http.StatusInternalServerError)
		return
	}
	doc := apub.WebFinger{
		Subject: h.ids.Subject(user),
		Links: []apub.WebFingerLink{
			{Rel: "self", Type: apub.ContentTypeAS, Href: h.ids.ActorURI(user)},
		},
	}
	w.Header().Set("Content-Type", "application/jrd+json")
	_ = json.NewEncoder(w).Encode(doc)
}

// GET /users/{name}
func (h *ActorHandler) Actor(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	a, err := h.actors.FindLocalActorByUsername(r.Context(), name)
	if err != nil {
		if errors.Is(err, repo.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "internal", http.StatusInternalServerError)
		return
	}
	actorURI := h.ids.ActorURI(a.Username)
	doc := apub.Actor{
		Context: []any{
			apub.ContextActivityStreams,
			apub.ContextSecurity,
		},
		ID:                actorURI,
		Type:              "Person",
		PreferredUsername: a.Username,
		Name:              a.DisplayName,
		Summary:           a.Bio,
		Inbox:             h.ids.Inbox(a.Username),
		Outbox:            h.ids.Outbox(a.Username),
		Followers:         h.ids.Followers(a.Username),
		Following:         h.ids.Following(a.Username),
		Endpoints:         apub.Endpoints{SharedInbox: h.ids.SharedInbox()},
		PublicKey: apub.PublicKey{
			ID:           h.ids.KeyID(a.Username),
			Owner:        actorURI,
			PublicKeyPEM: a.PublicKeyPEM,
		},
	}
	if a.AvatarURL != "" {
		doc.Icon = &apub.Image{Type: "Image", URL: a.AvatarURL}
	}
	w.Header().Set("Content-Type", apub.ContentTypeAS)
	_ = json.NewEncoder(w).Encode(doc)
}
