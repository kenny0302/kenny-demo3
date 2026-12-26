package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/fedtest"
	"github.com/kenny0302/plaza/services/federation-svc/internal/handler"
	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
	"github.com/kenny0302/plaza/services/federation-svc/internal/inbound"
	"github.com/kenny0302/plaza/services/federation-svc/internal/remotefetch"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// server is federation-svc's HTTP surface, routed as in main, on the
// in-memory store.
type server struct {
	http.Handler
	store      *repo.Memory
	ids        identity.Local
	published  atomic.Int32
	publishErr atomic.Pointer[error]
}

func newServer(t *testing.T) *server {
	t.Helper()
	ids, err := identity.New("https://plaza.test", "plaza.test")
	if err != nil {
		t.Fatal(err)
	}
	s := &server{store: repo.NewMemory(), ids: ids}
	publish := func(context.Context, events.Event) error {
		if err := s.publishErr.Load(); err != nil {
			return *err
		}
		s.published.Add(1)
		return nil
	}
	insecure := egress.Policy{AllowInsecure: true}
	actorH := handler.NewActorHandler(s.store, ids)
	inboxH := handler.NewInboxHandler(inbound.New(inbound.Config{
		Store:     s.store,
		Directory: remotefetch.New(insecure.Transport(), remotefetch.Options{Egress: insecure}),
		Publish:   publish,
		Hosts:     ids.Hosts(),
		Log:       zap.NewNop(),
	}), zap.NewNop())

	r := chi.NewRouter()
	r.Get("/.well-known/webfinger", actorH.WebFinger)
	r.Get("/users/{name}", actorH.Actor)
	r.Post("/inbox", inboxH.Handle)
	r.Post("/users/{name}/inbox", inboxH.Handle)
	s.Handler = r
	return s
}

func (s *server) do(r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func followBody(t *testing.T, remote *fedtest.Remote, name, id string) []byte {
	t.Helper()
	b, err := json.Marshal(apub.Activity{
		Context: apub.ContextActivityStreams,
		ID:      remote.URL + "/activities/" + id,
		Type:    "Follow",
		Actor:   remote.ActorURI(name),
		Object:  "https://plaza.test/users/kenny",
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The status code is the whole of what a remote server learns from the
// inbox; each one steers its retry behaviour.
func TestInboxStatusCodes(t *testing.T) {
	const sharedInbox = "http://plaza.test/inbox"
	key, otherKey := fedtest.Key(t, 1), fedtest.Key(t, 2)

	t.Run("202 for a verified activity, on both inbox routes", func(t *testing.T) {
		for _, target := range []string{sharedInbox, "http://plaza.test/users/kenny/inbox"} {
			s := newServer(t)
			remote := fedtest.NewRemote(t)
			remote.Publish(t, "alice", key)

			w := s.do(fedtest.SignedPost(t, target, remote.KeyID("alice"), key, followBody(t, remote, "alice", "1")))

			if w.Code != http.StatusAccepted {
				t.Errorf("POST %s = %d, want 202", target, w.Code)
			}
			if n := s.published.Load(); n != 1 {
				t.Errorf("POST %s published %d events, want 1", target, n)
			}
		}
	})

	t.Run("202 for a replay, published once", func(t *testing.T) {
		s := newServer(t)
		remote := fedtest.NewRemote(t)
		remote.Publish(t, "alice", key)
		body := followBody(t, remote, "alice", "1")

		first := s.do(fedtest.SignedPost(t, sharedInbox, remote.KeyID("alice"), key, body))
		second := s.do(fedtest.SignedPost(t, sharedInbox, remote.KeyID("alice"), key, body))

		if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
			t.Errorf("status = %d then %d, want 202 twice", first.Code, second.Code)
		}
		if n := s.published.Load(); n != 1 {
			t.Errorf("published %d events, want 1", n)
		}
	})

	t.Run("401 without a valid signature", func(t *testing.T) {
		s := newServer(t)
		remote := fedtest.NewRemote(t)
		remote.Publish(t, "alice", key)
		body := followBody(t, remote, "alice", "1")

		unsigned := httptest.NewRequest(http.MethodPost, sharedInbox, bytes.NewReader(body))
		wrongKey := fedtest.SignedPost(t, sharedInbox, remote.KeyID("alice"), otherKey, body)

		for name, r := range map[string]*http.Request{"unsigned": unsigned, "wrong key": wrongKey} {
			if w := s.do(r); w.Code != http.StatusUnauthorized {
				t.Errorf("%s: status = %d, want 401", name, w.Code)
			}
		}
		if n := s.published.Load(); n != 0 {
			t.Errorf("published %d events", n)
		}
	})

	t.Run("403 when the signer is not the actor", func(t *testing.T) {
		s := newServer(t)
		remote := fedtest.NewRemote(t)
		remote.Publish(t, "alice", key)
		remote.Publish(t, "mallory", otherKey)

		w := s.do(fedtest.SignedPost(t, sharedInbox, remote.KeyID("mallory"), otherKey, followBody(t, remote, "alice", "1")))

		if w.Code != http.StatusForbidden {
			t.Errorf("status = %d, want 403", w.Code)
		}
		if n := s.published.Load(); n != 0 {
			t.Errorf("published %d events", n)
		}
	})

	t.Run("400 for a signed body that is not an activity", func(t *testing.T) {
		s := newServer(t)
		remote := fedtest.NewRemote(t)
		remote.Publish(t, "alice", key)

		w := s.do(fedtest.SignedPost(t, sharedInbox, remote.KeyID("alice"), key, []byte(`{"hello":"world"}`)))

		if w.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want 400", w.Code)
		}
	})

	t.Run("413 for an oversized body", func(t *testing.T) {
		s := newServer(t)
		remote := fedtest.NewRemote(t)
		remote.Publish(t, "alice", key)
		body := bytes.Repeat([]byte(" "), inbound.MaxBodyBytes+1)

		w := s.do(fedtest.SignedPost(t, sharedInbox, remote.KeyID("alice"), key, body))

		if w.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("status = %d, want 413", w.Code)
		}
	})

	// The sender must retry, and the retry must be processed: answering 202
	// here (as the handler used to) loses the activity.
	t.Run("503 when the event cannot be published, then the retry succeeds", func(t *testing.T) {
		s := newServer(t)
		remote := fedtest.NewRemote(t)
		remote.Publish(t, "alice", key)
		body := followBody(t, remote, "alice", "1")
		busDown := errors.New("nats: timeout")
		s.publishErr.Store(&busDown)

		w := s.do(fedtest.SignedPost(t, sharedInbox, remote.KeyID("alice"), key, body))
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d while the bus is down, want 503", w.Code)
		}

		s.publishErr.Store(nil)
		w = s.do(fedtest.SignedPost(t, sharedInbox, remote.KeyID("alice"), key, body))
		if w.Code != http.StatusAccepted {
			t.Errorf("retry status = %d, want 202", w.Code)
		}
		if n := s.published.Load(); n != 1 {
			t.Errorf("published %d events after the retry, want 1", n)
		}
	})
}

func addKenny(t *testing.T, s *server) {
	t.Helper()
	s.store.AddLocalActor(repo.LocalActor{
		ID: 7, Username: "kenny", DisplayName: "Kenny", Bio: "hi",
		AvatarURL:    "https://cdn.plaza.test/kenny.png",
		PublicKeyPEM: fedtest.PublicPEM(t, fedtest.Key(t, 0)),
	})
}

// The actor document is where remote servers learn every URL of a local
// actor. All of them must be the ones the identity module hands out, since
// the delivery worker signs with that key id and the enqueuer addresses that
// followers collection.
func TestActorDocument(t *testing.T) {
	s := newServer(t)
	addKenny(t, s)

	w := s.do(httptest.NewRequest(http.MethodGet, "http://plaza.test/users/kenny", nil))

	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != apub.ContentTypeAS {
		t.Fatalf("status = %d, Content-Type = %q", w.Code, w.Header().Get("Content-Type"))
	}
	var doc apub.Actor
	if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	want := apub.Actor{
		Context:           []any{apub.ContextActivityStreams, apub.ContextSecurity},
		ID:                "https://plaza.test/users/kenny",
		Type:              "Person",
		PreferredUsername: "kenny",
		Name:              "Kenny",
		Summary:           "hi",
		Inbox:             "https://plaza.test/users/kenny/inbox",
		Outbox:            "https://plaza.test/users/kenny/outbox",
		Followers:         "https://plaza.test/users/kenny/followers",
		Following:         "https://plaza.test/users/kenny/following",
		Endpoints:         apub.Endpoints{SharedInbox: "https://plaza.test/inbox"},
		PublicKey: apub.PublicKey{
			ID:           "https://plaza.test/users/kenny#main-key",
			Owner:        "https://plaza.test/users/kenny",
			PublicKeyPEM: fedtest.PublicPEM(t, fedtest.Key(t, 0)),
		},
		Icon: &apub.Image{Type: "Image", URL: "https://cdn.plaza.test/kenny.png"},
	}
	got, _ := json.Marshal(doc)
	exp, _ := json.Marshal(want)
	if !bytes.Equal(got, exp) {
		t.Errorf("actor document\n got %s\nwant %s", got, exp)
	}
	if doc.PublicKey.ID != s.ids.KeyID("kenny") || doc.Followers != s.ids.Followers("kenny") {
		t.Errorf("actor document disagrees with the identity module")
	}

	if w := s.do(httptest.NewRequest(http.MethodGet, "http://plaza.test/users/nobody", nil)); w.Code != http.StatusNotFound {
		t.Errorf("unknown actor: status = %d, want 404", w.Code)
	}
}

func TestWebFinger(t *testing.T) {
	s := newServer(t)
	addKenny(t, s)
	get := func(query string) *httptest.ResponseRecorder {
		return s.do(httptest.NewRequest(http.MethodGet, "http://plaza.test/.well-known/webfinger"+query, nil))
	}

	w := get("?resource=acct:kenny@plaza.test")
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/jrd+json" {
		t.Fatalf("status = %d, Content-Type = %q", w.Code, w.Header().Get("Content-Type"))
	}
	var doc apub.WebFinger
	if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Subject != "acct:kenny@plaza.test" {
		t.Errorf("subject = %q", doc.Subject)
	}
	if len(doc.Links) != 1 || doc.Links[0].Rel != "self" || doc.Links[0].Type != apub.ContentTypeAS ||
		doc.Links[0].Href != "https://plaza.test/users/kenny" {
		t.Errorf("links = %+v", doc.Links)
	}

	for query, want := range map[string]int{
		"":                                    http.StatusBadRequest,
		"?resource=acct:nobody@plaza.test":    http.StatusNotFound,
		"?resource=acct:kenny@elsewhere.test": http.StatusNotFound,
		"?resource=https://plaza.test/users/kenny": http.StatusNotFound,
	} {
		if w := get(query); w.Code != want {
			t.Errorf("GET webfinger%s = %d, want %d", query, w.Code, want)
		}
	}
}
