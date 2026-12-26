package identity_test

import (
	"slices"
	"testing"

	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
)

func mustNew(t *testing.T, baseURL, domain string) identity.Local {
	t.Helper()
	l, err := identity.New(baseURL, domain)
	if err != nil {
		t.Fatalf("New(%q, %q): %v", baseURL, domain, err)
	}
	return l
}

func TestURLScheme(t *testing.T) {
	l := mustNew(t, "https://plaza.example", "plaza.example")

	got := map[string]string{
		"ActorURI":    l.ActorURI("kenny"),
		"KeyID":       l.KeyID("kenny"),
		"Inbox":       l.Inbox("kenny"),
		"Outbox":      l.Outbox("kenny"),
		"Followers":   l.Followers("kenny"),
		"Following":   l.Following("kenny"),
		"SharedInbox": l.SharedInbox(),
		"Subject":     l.Subject("kenny"),
	}
	want := map[string]string{
		"ActorURI":    "https://plaza.example/users/kenny",
		"KeyID":       "https://plaza.example/users/kenny#main-key",
		"Inbox":       "https://plaza.example/users/kenny/inbox",
		"Outbox":      "https://plaza.example/users/kenny/outbox",
		"Followers":   "https://plaza.example/users/kenny/followers",
		"Following":   "https://plaza.example/users/kenny/following",
		"SharedInbox": "https://plaza.example/inbox",
		"Subject":     "acct:kenny@plaza.example",
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("%s = %q, want %q", k, got[k], w)
		}
	}
}

// A base URL configured with a trailing slash must not put "//" into URLs
// that remote servers will cache as the actor's identity.
func TestTrailingSlashInBaseURL(t *testing.T) {
	l := mustNew(t, "https://plaza.example/", "plaza.example")
	if got, want := l.ActorURI("kenny"), "https://plaza.example/users/kenny"; got != want {
		t.Errorf("ActorURI = %q, want %q", got, want)
	}
}

func TestUsername(t *testing.T) {
	l := mustNew(t, "https://plaza.example", "plaza.example")

	cases := []struct {
		uri    string
		want   string
		wantOK bool
	}{
		{l.ActorURI("kenny"), "kenny", true},
		{"https://plaza.example/users/kenny", "kenny", true},

		// Not an actor URI: a URL below it, or the key id.
		{"https://plaza.example/users/kenny/inbox", "", false},
		{"https://plaza.example/users/kenny#main-key", "", false},
		{"https://plaza.example/users/kenny?x=1", "", false},
		{"https://plaza.example/users/", "", false},
		{"https://plaza.example/posts/01H", "", false},
		{"", "", false},

		// Same path on somebody else's server: a remote actor, never ours.
		{"https://mastodon.example/users/kenny", "", false},
		{"https://plaza.example.evil.test/users/kenny", "", false},
		{"http://plaza.example/users/kenny", "", false},
	}
	for _, tc := range cases {
		got, ok := l.Username(tc.uri)
		if got != tc.want || ok != tc.wantOK {
			t.Errorf("Username(%q) = %q, %v; want %q, %v", tc.uri, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestUsernameOfSubject(t *testing.T) {
	l := mustNew(t, "https://plaza.example", "plaza.example")

	cases := []struct {
		resource string
		want     string
		wantOK   bool
	}{
		{l.Subject("kenny"), "kenny", true},
		{"acct:kenny@plaza.example", "kenny", true},
		{"acct:kenny@mastodon.example", "", false},
		{"acct:kenny", "", false},
		{"acct:@plaza.example", "", false},
		{"kenny@plaza.example", "", false},
		{"https://plaza.example/users/kenny", "", false},
		{"", "", false},
	}
	for _, tc := range cases {
		got, ok := l.UsernameOfSubject(tc.resource)
		if got != tc.want || ok != tc.wantOK {
			t.Errorf("UsernameOfSubject(%q) = %q, %v; want %q, %v", tc.resource, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestNewRejectsUnusableConfig(t *testing.T) {
	cases := []struct{ baseURL, domain string }{
		{"", "plaza.example"},
		{"plaza.example", "plaza.example"},       // no scheme
		{"ftp://plaza.example", "plaza.example"}, // not http(s)
		{"https://plaza.example?x=1", "plaza.example"},
		{"https://plaza.example#frag", "plaza.example"},
		{"https://plaza.example", ""},
	}
	for _, tc := range cases {
		if _, err := identity.New(tc.baseURL, tc.domain); err == nil {
			t.Errorf("New(%q, %q) accepted", tc.baseURL, tc.domain)
		}
	}
}

// Hosts are what an inbound request's Host header may be. Dev runs on a
// non-default port with clients connecting directly, production behind the
// default port, where clients may or may not spell the port out.
func TestHosts(t *testing.T) {
	cases := []struct {
		baseURL, domain string
		want            []string
	}{
		{"https://plaza.example", "plaza.example", []string{"plaza.example", "plaza.example:443"}},
		{"https://social.plaza.example", "plaza.example", []string{"social.plaza.example", "social.plaza.example:443", "plaza.example"}},
		{"http://plaza.localhost:8081", "plaza.localhost", []string{"plaza.localhost:8081", "plaza.localhost"}},
		{"http://plaza.test", "plaza.test", []string{"plaza.test", "plaza.test:80"}},
		{"https://plaza.example:8443/", "plaza.example", []string{"plaza.example:8443", "plaza.example"}},
	}
	for _, tc := range cases {
		got := mustNew(t, tc.baseURL, tc.domain).Hosts()
		for _, w := range tc.want {
			if !slices.Contains(got, w) {
				t.Errorf("Hosts(%s, %s) = %v, missing %q", tc.baseURL, tc.domain, got, w)
			}
		}
		for _, g := range got {
			if !slices.Contains(tc.want, g) {
				t.Errorf("Hosts(%s, %s) = %v, unexpected %q", tc.baseURL, tc.domain, got, g)
			}
		}
	}
}
