package remotefetch_test

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/fedtest"
	"github.com/kenny0302/plaza/services/federation-svc/internal/remotefetch"
)

// local returns a Fetcher allowed to talk to the httptest servers, which are
// plain http on loopback.
func local() *remotefetch.Fetcher {
	return remotefetch.New(http.DefaultTransport, remotefetch.Options{
		UserAgent: "Plaza-test",
		Egress:    egress.Policy{AllowInsecure: true},
	})
}

func TestActorReturnsTheDocumentsActor(t *testing.T) {
	remote := fedtest.NewRemote(t)
	key := fedtest.Key(t, 1)
	doc := remote.Document(t, "alice", key)
	doc.Name = "Alice"
	doc.Icon = &apub.Image{Type: "Image", URL: remote.URL + "/alice.png"}
	remote.Serve(t, "alice", doc)

	got, err := local().Actor(context.Background(), remote.ActorURI("alice"))
	if err != nil {
		t.Fatalf("Actor: %v", err)
	}
	if got.ActorURI != remote.ActorURI("alice") || got.PublicKeyID != remote.KeyID("alice") {
		t.Errorf("actor = %q with key %q", got.ActorURI, got.PublicKeyID)
	}
	if remotefetch.KeyOwnerURI(got.PublicKeyID) != got.ActorURI {
		t.Errorf("KeyOwnerURI(%q) is not the actor %q", got.PublicKeyID, got.ActorURI)
	}
	if got.PublicKeyPEM != fedtest.PublicPEM(t, key) {
		t.Errorf("returned a different public key than the one published")
	}
	if got.Username != "alice" || got.Domain != remote.Host() {
		t.Errorf("username@domain = %s@%s", got.Username, got.Domain)
	}
	if got.InboxURL != remote.ActorURI("alice")+"/inbox" || got.SharedInbox != remote.URL+"/inbox" {
		t.Errorf("inbox = %q, shared inbox = %q", got.InboxURL, got.SharedInbox)
	}
	if got.DisplayName != "Alice" || got.AvatarURL != remote.URL+"/alice.png" {
		t.Errorf("name = %q, avatar = %q", got.DisplayName, got.AvatarURL)
	}
}

// pemOfBits is a public key PEM whose modulus has exactly bits bits. Nobody
// holds the private half; only its size matters here.
func pemOfBits(t *testing.T, bits int) string {
	t.Helper()
	n := new(big.Int).Lsh(big.NewInt(1), uint(bits-1))
	n.SetBit(n, 0, 1)
	der, err := x509.MarshalPKIXPublicKey(&rsa.PublicKey{N: n, E: 65537})
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

// Each forged or unusable document is refused before it can be remembered
// or stored. What is returned here ends up in the actor cache and its inbox
// URLs become delivery targets, so every kept field is vetted.
func TestActorRejectsDocumentsItMustNotBelieveOrStore(t *testing.T) {
	victim := fedtest.NewRemote(t)
	attackerKey := fedtest.Key(t, 2)

	cases := []struct {
		name  string
		forge func(doc *apub.Actor, attacker *fedtest.Remote)
	}{
		// Identity: the document must be this URL's own.
		{"claims another actor's id", func(doc *apub.Actor, _ *fedtest.Remote) {
			// The classic poisoning: my URL, your identity, my key.
			doc.ID = victim.ActorURI("alice")
			doc.PublicKey.Owner = victim.ActorURI("alice")
		}},
		{"claims another actor's id and key id", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.ID = victim.ActorURI("alice")
			doc.PublicKey.Owner = victim.ActorURI("alice")
			doc.PublicKey.ID = victim.KeyID("alice")
		}},
		{"publishes a key id of another actor", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.PublicKey.ID = victim.KeyID("alice")
		}},
		{"key id is the actor id itself, no fragment", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.PublicKey.ID = doc.ID
		}},
		{"key id merely starts like the actor id", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.PublicKey.ID = doc.ID + "-evil#main-key"
		}},
		{"oversized key id", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.PublicKey.ID = doc.ID + "#" + strings.Repeat("k", egress.MaxURLBytes)
		}},
		{"key is owned by someone else", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.PublicKey.Owner = victim.ActorURI("alice")
		}},

		// The key: one httpsig will accept.
		{"no key", func(doc *apub.Actor, _ *fedtest.Remote) { doc.PublicKey.PublicKeyPEM = "" }},
		{"key is not PEM", func(doc *apub.Actor, _ *fedtest.Remote) { doc.PublicKey.PublicKeyPEM = "ssh-rsa AAAA" }},
		{"1024-bit key", func(doc *apub.Actor, _ *fedtest.Remote) { doc.PublicKey.PublicKeyPEM = pemOfBits(t, 1024) }},
		{"16384-bit key", func(doc *apub.Actor, _ *fedtest.Remote) { doc.PublicKey.PublicKeyPEM = pemOfBits(t, 16384) }},
		{"megabit key", func(doc *apub.Actor, _ *fedtest.Remote) { doc.PublicKey.PublicKeyPEM = pemOfBits(t, 1<<20) }},
		{"valid key buried in padding", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.PublicKey.PublicKeyPEM = strings.Repeat("\n", 5000) + doc.PublicKey.PublicKeyPEM
		}},

		// Username.
		{"no username", func(doc *apub.Actor, _ *fedtest.Remote) { doc.PreferredUsername = "" }},
		{"oversized username", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.PreferredUsername = strings.Repeat("a", 256)
		}},

		// Inboxes: where we will POST to.
		{"no inbox", func(doc *apub.Actor, _ *fedtest.Remote) { doc.Inbox = "" }},
		{"inbox is not a URL", func(doc *apub.Actor, _ *fedtest.Remote) { doc.Inbox = "inbox" }},
		{"inbox is a relative URL", func(doc *apub.Actor, _ *fedtest.Remote) { doc.Inbox = "/users/mallory/inbox" }},
		{"inbox is not http", func(doc *apub.Actor, _ *fedtest.Remote) { doc.Inbox = "gopher://remote.example/inbox" }},
		{"inbox carries credentials", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.Inbox = "http://user:pass@remote.example/inbox"
		}},
		{"oversized inbox URL", func(doc *apub.Actor, a *fedtest.Remote) {
			doc.Inbox = a.URL + "/" + strings.Repeat("a", egress.MaxURLBytes)
		}},
		{"shared inbox is not a URL", func(doc *apub.Actor, _ *fedtest.Remote) { doc.Endpoints.SharedInbox = "shared" }},
		{"oversized shared inbox URL", func(doc *apub.Actor, a *fedtest.Remote) {
			doc.Endpoints.SharedInbox = a.URL + "/" + strings.Repeat("a", egress.MaxURLBytes)
		}},

		// NUL: Postgres cannot store it.
		{"NUL in username", func(doc *apub.Actor, _ *fedtest.Remote) { doc.PreferredUsername = "mal\x00lory" }},
		{"NUL in name", func(doc *apub.Actor, _ *fedtest.Remote) { doc.Name = "Mal\x00lory" }},
		{"NUL in inbox", func(doc *apub.Actor, _ *fedtest.Remote) { doc.Inbox += "\x00" }},
		{"NUL in shared inbox", func(doc *apub.Actor, _ *fedtest.Remote) { doc.Endpoints.SharedInbox += "\x00" }},
		{"NUL in key PEM", func(doc *apub.Actor, _ *fedtest.Remote) { doc.PublicKey.PublicKeyPEM += "\x00" }},
		{"NUL in icon URL", func(doc *apub.Actor, _ *fedtest.Remote) {
			doc.Icon = &apub.Image{Type: "Image", URL: "http://remote.example/a\x00.png"}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			attacker := fedtest.NewRemote(t)
			doc := attacker.Document(t, "mallory", attackerKey)
			tc.forge(&doc, attacker)
			attacker.Serve(t, "mallory", doc)

			got, err := local().Actor(context.Background(), attacker.ActorURI("mallory"))
			if err == nil {
				t.Fatalf("document accepted as actor %q with key %q", got.ActorURI, got.PublicKeyID)
			}
		})
	}
}

// Under the strict policy the inboxes of an actor must be deliverable under
// that policy too: stored now, they are POSTed to later.
func TestActorRejectsInboxesTheStrictPolicyForbids(t *testing.T) {
	const actorURI = "https://remote.example/users/alice"
	for name, forge := range map[string]func(doc *apub.Actor){
		"plain http inbox":          func(doc *apub.Actor) { doc.Inbox = "http://remote.example/inbox" },
		"inbox on loopback":         func(doc *apub.Actor) { doc.Inbox = "https://127.0.0.1/inbox" },
		"inbox on metadata address": func(doc *apub.Actor) { doc.Inbox = "https://169.254.169.254/latest" },
		"inbox on localhost":        func(doc *apub.Actor) { doc.Inbox = "https://localhost/inbox" },
		"shared inbox on private":   func(doc *apub.Actor) { doc.Endpoints.SharedInbox = "https://10.0.0.5/inbox" },
		"shared inbox plain http":   func(doc *apub.Actor) { doc.Endpoints.SharedInbox = "http://remote.example/inbox" },
	} {
		t.Run(name, func(t *testing.T) {
			doc := publicActor(t, actorURI)
			forge(&doc)
			f := remotefetch.New(serving(t, actorURI, doc), remotefetch.Options{})

			if got, err := f.Actor(context.Background(), actorURI); err == nil {
				t.Fatalf("accepted an actor with inbox %q and shared inbox %q", got.InboxURL, got.SharedInbox)
			}
		})
	}
}

// Decoration that is too long is dropped; the actor is still usable.
func TestActorDropsOversizedDecoration(t *testing.T) {
	remote := fedtest.NewRemote(t)
	doc := remote.Document(t, "alice", fedtest.Key(t, 1))
	doc.Name = strings.Repeat("A", 1025)
	doc.Icon = &apub.Image{Type: "Image", URL: remote.URL + "/" + strings.Repeat("a", egress.MaxURLBytes)}
	remote.Serve(t, "alice", doc)

	got, err := local().Actor(context.Background(), remote.ActorURI("alice"))
	if err != nil {
		t.Fatalf("Actor: %v", err)
	}
	if got.DisplayName != "" || got.AvatarURL != "" {
		t.Errorf("kept a %d-byte name and a %d-byte avatar URL", len(got.DisplayName), len(got.AvatarURL))
	}
}

func TestActorRejectsUnavailableOrBrokenDocuments(t *testing.T) {
	serve := func(status int, contentType, body string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", contentType)
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}))
		t.Cleanup(srv.Close)
		return srv.URL + "/users/alice"
	}
	cases := map[string]string{
		"not found":    serve(http.StatusNotFound, apub.ContentTypeAS, "nope"),
		"gone":         serve(http.StatusGone, apub.ContentTypeAS, ""),
		"server error": serve(http.StatusInternalServerError, apub.ContentTypeAS, ""),
		"not JSON":     serve(http.StatusOK, apub.ContentTypeAS, "<html>hello</html>"),
	}
	for name, uri := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := local().Actor(context.Background(), uri); err == nil {
				t.Fatal("Actor returned an actor")
			}
		})
	}
}

// Only a response that calls itself ActivityPub is read as an actor. Any
// endpoint that echoes input (a search page, an upload, an error page) could
// otherwise be made to "publish" one.
func TestActorRequiresAnActivityPubContentType(t *testing.T) {
	cases := map[string]bool{
		"application/activity+json":                                            true,
		"application/activity+json; charset=utf-8":                             true,
		`application/ld+json; profile="https://www.w3.org/ns/activitystreams"`: true,
		"Application/Activity+JSON":                                            true,
		"application/json":                                                     false,
		"application/json; profile=\"https://www.w3.org/ns/activitystreams\"":  false,
		"text/html":                         false,
		"text/plain; charset=utf-8":         false,
		"application/octet-stream":          false,
		"":                                  false,
		"application/activity+json garbage": false,
	}
	for contentType, wantOK := range cases {
		t.Run(contentType, func(t *testing.T) {
			var uri string
			key := fedtest.Key(t, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				b, _ := json.Marshal(apub.Actor{
					ID: uri, Type: "Person", PreferredUsername: "alice", Inbox: uri + "/inbox",
					PublicKey: apub.PublicKey{ID: uri + "#main-key", Owner: uri, PublicKeyPEM: fedtest.PublicPEM(t, key)},
				})
				w.Header()["Content-Type"] = []string{contentType}
				_, _ = w.Write(b)
			}))
			t.Cleanup(srv.Close)
			uri = srv.URL + "/users/alice"

			_, err := local().Actor(context.Background(), uri)
			if (err == nil) != wantOK {
				t.Errorf("Content-Type %q: err = %v, want accepted=%v", contentType, err, wantOK)
			}
		})
	}
}

// A hostile server must not be able to make us buffer an unbounded response.
func TestActorCapsTheResponseSize(t *testing.T) {
	remote := fedtest.NewRemote(t)
	doc := remote.Document(t, "alice", fedtest.Key(t, 1))
	doc.Summary = strings.Repeat("x", 2<<20) // valid JSON, valid actor, 2 MiB
	remote.Serve(t, "alice", doc)

	if _, err := local().Actor(context.Background(), remote.ActorURI("alice")); err == nil {
		t.Fatal("a 2 MiB actor document was accepted")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func response(status int, header http.Header, body []byte) *http.Response {
	if header == nil {
		header = http.Header{}
	}
	return &http.Response{
		StatusCode: status, Status: http.StatusText(status), Header: header,
		Body: io.NopCloser(bytes.NewReader(body)), ProtoMajor: 1, ProtoMinor: 1,
	}
}

func activityJSON(t *testing.T, doc apub.Actor) *http.Response {
	t.Helper()
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return response(http.StatusOK, http.Header{"Content-Type": {apub.ContentTypeAS}}, b)
}

// publicActor is a well-formed actor document for a public https actor URI.
func publicActor(t *testing.T, actorURI string) apub.Actor {
	t.Helper()
	return apub.Actor{
		ID: actorURI, Type: "Person", PreferredUsername: "alice", Inbox: actorURI + "/inbox",
		PublicKey: apub.PublicKey{
			ID: actorURI + "#main-key", Owner: actorURI, PublicKeyPEM: fedtest.PublicPEM(t, fedtest.Key(t, 1)),
		},
	}
}

// serving is a remote server, reachable only through this RoundTripper,
// that serves doc at url and 404 elsewhere.
func serving(t *testing.T, url string, doc apub.Actor) http.RoundTripper {
	t.Helper()
	return roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != url {
			return response(http.StatusNotFound, nil, nil), nil
		}
		return activityJSON(t, doc), nil
	})
}

// Under the strict policy the actor URI is an instruction, from an
// unauthenticated stranger, to make an HTTP request. These are the requests
// we refuse to make at all: nothing may reach the transport.
func TestActorRefusesUnsafeURLsByDefault(t *testing.T) {
	cases := map[string]string{
		"plain http":            "http://remote.example/users/alice",
		"not http at all":       "file:///etc/passwd",
		"loopback v4":           "https://127.0.0.1/users/alice",
		"loopback v4 with port": "https://127.0.0.1:8443/users/alice",
		"loopback v6":           "https://[::1]/users/alice",
		"localhost":             "https://localhost/users/alice",
		"private 10/8":          "https://10.0.0.5/users/alice",
		"private 172.16/12":     "https://172.16.3.4/users/alice",
		"private 192.168/16":    "https://192.168.1.1/users/alice",
		"private v6 (fc00::/7)": "https://[fd00::1]/users/alice",
		"link-local metadata":   "https://169.254.169.254/latest/meta-data",
		"link-local v6":         "https://[fe80::1]/users/alice",
		"CGNAT":                 "https://100.64.0.1/users/alice",
		"NAT64":                 "https://[64:ff9b::7f00:1]/users/alice",
		"unspecified":           "https://0.0.0.0/users/alice",
		"credentials in URL":    "https://user:pass@remote.example/users/alice",
		"no host":               "https:///users/alice",
		"oversized":             "https://remote.example/" + strings.Repeat("a", egress.MaxURLBytes),
		"empty":                 "",
	}
	for name, uri := range cases {
		t.Run(name, func(t *testing.T) {
			var sent atomic.Int32
			f := remotefetch.New(roundTripFunc(func(*http.Request) (*http.Response, error) {
				sent.Add(1)
				return response(http.StatusNotFound, nil, nil), nil
			}), remotefetch.Options{})

			if _, err := f.Actor(context.Background(), uri); err == nil {
				t.Fatalf("Actor(%q) returned an actor", uri)
			}
			if n := sent.Load(); n != 0 {
				t.Fatalf("Actor(%q) sent %d requests, want none", uri, n)
			}
		})
	}
}

// The safe default still works for what it is meant for: a public https
// actor URL.
func TestActorFetchesPublicHTTPSByDefault(t *testing.T) {
	const actorURI = "https://remote.example/users/alice"
	doc := publicActor(t, actorURI)
	f := remotefetch.New(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != actorURI {
			t.Errorf("fetched %q, want %q", r.URL, actorURI)
		}
		if !strings.Contains(r.Header.Get("Accept"), "application/activity+json") {
			t.Errorf("Accept = %q", r.Header.Get("Accept"))
		}
		if ua := r.Header.Get("User-Agent"); ua != "Plaza-test" {
			t.Errorf("User-Agent = %q", ua)
		}
		return activityJSON(t, doc), nil
	}), remotefetch.Options{UserAgent: "Plaza-test"})

	got, err := f.Actor(context.Background(), actorURI)
	if err != nil {
		t.Fatalf("Actor: %v", err)
	}
	if got.ActorURI != actorURI || got.Domain != "remote.example" {
		t.Errorf("actor = %q on %q", got.ActorURI, got.Domain)
	}
}

// A redirect is the remote server choosing our next URL, so it must pass the
// same checks: a public https URL may not bounce us to an internal address.
func TestActorRefusesRedirectToUnsafeURL(t *testing.T) {
	for name, location := range map[string]string{
		"to metadata address": "https://169.254.169.254/latest/meta-data",
		"to plain http":       "http://remote.example/users/alice",
		"to loopback":         "https://127.0.0.1/users/alice",
	} {
		t.Run(name, func(t *testing.T) {
			var urls []string
			f := remotefetch.New(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				urls = append(urls, r.URL.String())
				return response(http.StatusFound, http.Header{"Location": {location}}, nil), nil
			}), remotefetch.Options{})

			if _, err := f.Actor(context.Background(), "https://remote.example/users/alice"); err == nil {
				t.Fatal("Actor returned an actor")
			}
			if len(urls) != 1 {
				t.Fatalf("requests sent to %v, want only the first URL", urls)
			}
		})
	}
}

// The document is believed to speak for the host that was asked. If a
// redirect may leave that host, an open redirect on victim.example lets
// evil.example answer as any actor "on" victim.example: the document only
// has to repeat the URL that was requested as its id.
//
// This is a rule about whose word is taken, not about where we may connect,
// so it holds under the insecure policy too.
func TestActorRefusesRedirectToAnotherHost(t *testing.T) {
	const asked = "https://victim.example/redirect?to=evil"
	forged := publicActor(t, asked)

	policies := map[string]egress.Policy{"strict": {}, "insecure": {AllowInsecure: true}}
	locations := map[string]string{
		"another host":        "https://evil.example/doc",
		"another port":        "https://victim.example:8443/doc",
		"a subdomain":         "https://evil.victim.example/doc",
		"a look-alike host":   "https://victim.example.evil.example/doc",
		"downgrade of scheme": "http://victim.example/doc",
		"protocol-relative":   "//evil.example/doc",
	}
	for policyName, policy := range policies {
		for name, location := range locations {
			t.Run(policyName+"/"+name, func(t *testing.T) {
				var urls []string
				f := remotefetch.New(roundTripFunc(func(r *http.Request) (*http.Response, error) {
					urls = append(urls, r.URL.String())
					if r.URL.String() == asked {
						return response(http.StatusFound, http.Header{"Location": {location}}, nil), nil
					}
					return activityJSON(t, forged), nil // whoever is asked next plays along
				}), remotefetch.Options{Egress: policy})

				if got, err := f.Actor(context.Background(), asked); err == nil {
					t.Fatalf("a document served by another host was accepted as %q", got.ActorURI)
				}
				if len(urls) != 1 {
					t.Fatalf("requests sent to %v, want only the URL asked for", urls)
				}
			})
		}
	}
}

// A redirect that stays on the server is that server's own business (a
// canonical URL, a trailing slash) and is followed.
func TestActorFollowsRedirectOnTheSameHost(t *testing.T) {
	const asked = "https://remote.example/users/alice"
	doc := publicActor(t, asked)
	f := remotefetch.New(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() == asked {
			return response(http.StatusFound, http.Header{"Location": {"/ap/users/alice"}}, nil), nil
		}
		if r.URL.String() != "https://remote.example/ap/users/alice" {
			t.Errorf("unexpected request to %s", r.URL)
		}
		return activityJSON(t, doc), nil
	}), remotefetch.Options{})

	got, err := f.Actor(context.Background(), asked)
	if err != nil {
		t.Fatalf("Actor: %v", err)
	}
	if got.ActorURI != asked {
		t.Errorf("actor = %q", got.ActorURI)
	}
}
