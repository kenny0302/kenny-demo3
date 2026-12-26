// Package identity is the one place that knows Plaza's local actor URL
// scheme. Every URL a remote server sees for a local account (the actor URI,
// its signing key id, its collections, the WebFinger subject) is built here
// from the configured base URL, and the inverse (which local username does
// this URI name) is answered here too. Nothing else may assemble or parse
// these strings: a remote server caches them, so two spellings of the same
// actor are two different actors to the rest of the Fediverse.
package identity

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
)

const (
	usersPath   = "/users/"
	keyFragment = "#main-key"
	acctScheme  = "acct:"
)

// Local is the URL scheme of the actors hosted by this Plaza instance.
type Local struct {
	baseURL string // no trailing slash
	domain  string
	hosts   []string
}

// New builds the scheme from the public base URL (for example
// "https://plaza.example") and the WebFinger domain (for example
// "plaza.example").
func New(baseURL, domain string) (Local, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return Local{}, fmt.Errorf("identity: base URL: %w", err)
	}
	if (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return Local{}, fmt.Errorf("identity: base URL %q must be an absolute http(s) URL", baseURL)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return Local{}, fmt.Errorf("identity: base URL %q must not carry a query or fragment", baseURL)
	}
	if domain == "" {
		return Local{}, errors.New("identity: domain is empty")
	}
	// The Host a client sends for the base URL: host[:port] as written,
	// and, when the port is the scheme's default and therefore left out,
	// the spelling that names it anyway.
	hosts := []string{u.Host, domain}
	if u.Port() == "" {
		port := "443"
		if u.Scheme == "http" {
			port = "80"
		}
		hosts = append(hosts, u.Host+":"+port)
	}
	return Local{baseURL: strings.TrimRight(baseURL, "/"), domain: domain, hosts: hosts}, nil
}

// Hosts returns the Host header values this instance is addressed by: the
// base URL's host and the WebFinger domain. A signed request carrying any
// other Host was signed for some other server.
func (l Local) Hosts() []string { return slices.Clone(l.hosts) }

// ActorURI is the ActivityPub id of the local account username.
func (l Local) ActorURI(username string) string { return l.baseURL + usersPath + username }

// KeyID is the id of the key that signs username's outbound activities.
func (l Local) KeyID(username string) string { return l.ActorURI(username) + keyFragment }

func (l Local) Inbox(username string) string     { return l.ActorURI(username) + "/inbox" }
func (l Local) Outbox(username string) string    { return l.ActorURI(username) + "/outbox" }
func (l Local) Followers(username string) string { return l.ActorURI(username) + "/followers" }
func (l Local) Following(username string) string { return l.ActorURI(username) + "/following" }

// SharedInbox is the instance-wide inbox every local actor advertises.
func (l Local) SharedInbox() string { return l.baseURL + "/inbox" }

// Subject is username's WebFinger subject, "acct:<username>@<domain>".
func (l Local) Subject(username string) string { return acctScheme + username + "@" + l.domain }

// Username returns the local username that actorURI names. It reports false
// for any URI that is not exactly an actor URI under our base URL, so a
// remote actor's URI can never be mistaken for a local account.
func (l Local) Username(actorURI string) (string, bool) {
	name, ok := strings.CutPrefix(actorURI, l.baseURL+usersPath)
	if !ok || name == "" || strings.ContainsAny(name, "/#?") {
		return "", false
	}
	return name, true
}

// UsernameOfSubject returns the local username a WebFinger resource names.
// It reports false for anything but "acct:<username>@<our domain>".
func (l Local) UsernameOfSubject(resource string) (string, bool) {
	rest, ok := strings.CutPrefix(resource, acctScheme)
	if !ok {
		return "", false
	}
	name, domain, ok := strings.Cut(rest, "@")
	if !ok || name == "" || domain != l.domain {
		return "", false
	}
	return name, true
}
