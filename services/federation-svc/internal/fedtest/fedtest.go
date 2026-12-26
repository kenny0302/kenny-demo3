// Package fedtest holds the stand-ins federation-svc's tests share for the
// one thing they cannot reach: other ActivityPub servers. Remote is a remote
// server's actor endpoints on an httptest listener; SignedPost is what such
// a server sends to an inbox.
//
// It is imported by tests only.
package fedtest

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/pkg/httpsig"
)

var (
	keysMu sync.Mutex
	keys   = map[int]*rsa.PrivateKey{}
)

// Key returns the i-th test key pair. Keys are generated once per process:
// RSA key generation is slow enough to dominate a test run otherwise.
func Key(t testing.TB, i int) *rsa.PrivateKey {
	t.Helper()
	keysMu.Lock()
	defer keysMu.Unlock()
	if k, ok := keys[i]; ok {
		return k
	}
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	keys[i] = k
	return k
}

// PublicPEM encodes k's public half as an actor document carries it.
func PublicPEM(t testing.TB, k *rsa.PrivateKey) string {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(&k.PublicKey)
	if err != nil {
		t.Fatalf("marshal public key: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

// PrivatePEM encodes k as the accounts table stores a local actor's key.
func PrivatePEM(k *rsa.PrivateKey) string {
	return string(pem.EncodeToMemory(&pem.Block{
		Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(k),
	}))
}

// Remote is a remote ActivityPub server's actor endpoints. It serves the
// documents it was given at <URL>/users/<name> and counts the fetches.
type Remote struct {
	URL string

	mu      sync.Mutex
	docs    map[string][]byte // by request path
	fetches map[string]int    // by request path
}

// NewRemote starts a remote server that is shut down when the test ends.
func NewRemote(t testing.TB) *Remote {
	t.Helper()
	r := &Remote{docs: map[string][]byte{}, fetches: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.fetches[req.URL.Path]++
		doc, ok := r.docs[req.URL.Path]
		r.mu.Unlock()
		if !ok {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", apub.ContentTypeAS)
		_, _ = w.Write(doc)
	}))
	t.Cleanup(srv.Close)
	r.URL = srv.URL
	return r
}

// Host is the server's host:port, as it appears in its actors' URIs.
func (r *Remote) Host() string { return strings.TrimPrefix(r.URL, "http://") }

// ActorURI is the id of the actor called name on this server.
func (r *Remote) ActorURI(name string) string { return r.URL + "/users/" + name }

// KeyID is the id of name's signing key.
func (r *Remote) KeyID(name string) string { return r.ActorURI(name) + "#main-key" }

// Document returns a well-formed actor document for name publishing key.
func (r *Remote) Document(t testing.TB, name string, key *rsa.PrivateKey) apub.Actor {
	t.Helper()
	uri := r.ActorURI(name)
	return apub.Actor{
		Context:           []any{apub.ContextActivityStreams, apub.ContextSecurity},
		ID:                uri,
		Type:              "Person",
		PreferredUsername: name,
		Inbox:             uri + "/inbox",
		Outbox:            uri + "/outbox",
		Followers:         uri + "/followers",
		Following:         uri + "/following",
		Endpoints:         apub.Endpoints{SharedInbox: r.URL + "/inbox"},
		PublicKey: apub.PublicKey{
			ID:           r.KeyID(name),
			Owner:        uri,
			PublicKeyPEM: PublicPEM(t, key),
		},
	}
}

// Serve makes the server answer GET /users/<name> with doc, replacing what
// it served there before. doc need not be honest: tests of the checks on
// fetched documents serve forged ones.
func (r *Remote) Serve(t testing.TB, name string, doc apub.Actor) {
	t.Helper()
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal actor: %v", err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.docs["/users/"+name] = b
}

// Publish serves a well-formed actor document for name publishing key.
func (r *Remote) Publish(t testing.TB, name string, key *rsa.PrivateKey) {
	t.Helper()
	r.Serve(t, name, r.Document(t, name, key))
}

// Fetches is how many times name's actor document was requested.
func (r *Remote) Fetches(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fetches["/users/"+name]
}

// SignedPost returns a POST of body to target, signed with key as keyID the
// way a remote server signs a delivery.
func SignedPost(t testing.TB, target, keyID string, key *rsa.PrivateKey, body []byte) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	req.Header.Set("Content-Type", apub.ContentTypeAS)
	if err := httpsig.Sign(req, keyID, key, body); err != nil {
		t.Fatalf("sign: %v", err)
	}
	return req
}
