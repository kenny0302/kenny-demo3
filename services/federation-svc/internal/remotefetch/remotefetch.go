// Package remotefetch is Plaza's view of the remote actor directory: the
// actor documents other Fediverse servers publish. Its one question is "what
// does the server at this URI say this actor is?", answered by fetching the
// document over HTTP and refusing every document that does not prove it is
// that actor's own.
//
// The servers asked are true external systems and the URLs come from
// unauthenticated input, so everything here is defensive: where we connect
// (egress.Policy), how long and how much we read, and every field we keep,
// because what is returned ends up in the store and its inbox URLs become
// delivery targets. Caching is not done here; the caller (inbound) decides
// how long an answer stays good.
package remotefetch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/pkg/httpsig"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

const (
	fetchTimeout = 10 * time.Second
	// Actor documents are a few KiB. The cap keeps a hostile server from
	// making us buffer an arbitrarily large response.
	maxActorBytes = 1 << 20
	maxRedirects  = 3

	// Caps on the fields of an actor document that are stored. URLs are
	// capped by egress.MaxURLBytes.
	//
	// Usernames are short handles everywhere (Mastodon allows 30
	// characters); 255 bytes leaves room for any implementation.
	maxUsernameBytes = 255
	// An 8192-bit key, the largest httpsig accepts, is about 1.5 KiB of PEM.
	maxKeyPEMBytes = 4096
	// Display names are free text. One longer than this is dropped, not
	// refused: it is decoration, and its owner should still be able to
	// federate.
	maxDisplayNameBytes = 1024
)

// Options configures a Fetcher.
type Options struct {
	UserAgent string
	// Egress is the rule for the URLs fetched and the inbox URLs accepted.
	// The zero value is the strict production rule.
	Egress egress.Policy
}

// Fetcher fetches and validates remote actor documents.
type Fetcher struct {
	client *http.Client
	opts   Options
}

// New returns a Fetcher that sends its requests through transport, the seam
// to the remote servers (in production opts.Egress.Transport(), which checks
// addresses at connect time). The timeout and the redirect policy are the
// Fetcher's own and cannot be loosened by the caller.
func New(transport http.RoundTripper, opts Options) *Fetcher {
	f := &Fetcher{opts: opts}
	f.client = &http.Client{
		Transport: transport,
		Timeout:   fetchTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > maxRedirects {
				return errors.New("too many redirects")
			}
			// The document will be believed to speak for the host that was
			// asked. If another host may answer in its place (an open
			// redirect is enough), that host can pose as any actor of the
			// first one. So a redirect stays on the server it started on.
			if first := via[0].URL; req.URL.Scheme != first.Scheme || req.URL.Host != first.Host {
				return fmt.Errorf("refusing redirect from %s to another host (%s)", first.Host, req.URL.Host)
			}
			return f.opts.Egress.CheckURL(req.URL.String())
		},
	}
	return f
}

// KeyOwnerURI returns the URI of the actor document that must publish keyID:
// the key id without its fragment (Mastodon's "<actor>#main-key" form). Key
// ids that live at their own path instead of a fragment are not supported.
func KeyOwnerURI(keyID string) string {
	uri, _, _ := strings.Cut(keyID, "#")
	return uri
}

// Actor fetches the actor whose id is actorURI.
//
// An actor is returned only when the document served at actorURI, by the
// host of actorURI and as an ActivityPub media type,
//
//   - names itself by exactly that URI,
//   - publishes a key whose id is a fragment of that URI (so that
//     KeyOwnerURI of the returned PublicKeyID is the returned ActorURI),
//     owned by the actor itself, and acceptable to httpsig,
//   - and has an inbox (and shared inbox, if any) we would be allowed to
//     deliver to.
//
// Without the first two a server could serve, at its own URL, a document
// claiming another actor's id with its own key, and be trusted as that
// actor. The result does not depend on who asked or why, so the caller may
// remember it.
func (f *Fetcher) Actor(ctx context.Context, actorURI string) (repo.RemoteActor, error) {
	if err := f.opts.Egress.CheckURL(actorURI); err != nil {
		return repo.RemoteActor{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, actorURI, http.NoBody)
	if err != nil {
		return repo.RemoteActor{}, fmt.Errorf("actor request: %w", err)
	}
	req.Header.Set("Accept", apub.ContentTypeAS)
	req.Header.Set("User-Agent", f.opts.UserAgent)
	resp, err := f.client.Do(req)
	if err != nil {
		return repo.RemoteActor{}, fmt.Errorf("fetch actor: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return repo.RemoteActor{}, fmt.Errorf("fetch actor: status %d", resp.StatusCode)
	}
	// Any page that echoes user input can be made to contain something
	// shaped like an actor. Only a server that says "this is ActivityPub"
	// is taken at its word.
	if ct := resp.Header.Get("Content-Type"); !isActivityJSON(ct) {
		return repo.RemoteActor{}, fmt.Errorf("fetch actor: Content-Type %q is not ActivityPub", ct)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxActorBytes+1))
	if err != nil {
		return repo.RemoteActor{}, fmt.Errorf("read actor: %w", err)
	}
	if len(body) > maxActorBytes {
		return repo.RemoteActor{}, fmt.Errorf("actor document larger than %d bytes", maxActorBytes)
	}

	var doc apub.Actor
	if err := json.Unmarshal(body, &doc); err != nil {
		return repo.RemoteActor{}, fmt.Errorf("decode actor: %w", err)
	}
	return f.accept(doc, actorURI)
}

func isActivityJSON(contentType string) bool {
	mt, _, err := mime.ParseMediaType(contentType)
	return err == nil && (mt == "application/activity+json" || mt == "application/ld+json")
}

// accept turns the document fetched from actorURI into a RemoteActor, or
// says why it must not be believed or stored.
func (f *Fetcher) accept(doc apub.Actor, actorURI string) (repo.RemoteActor, error) {
	key := doc.PublicKey
	icon := ""
	if doc.Icon != nil {
		icon = doc.Icon.URL
	}
	// Postgres cannot store a NUL in text, and nothing legitimate contains
	// one: refuse the document rather than fail on it later.
	for _, field := range []string{
		doc.ID, doc.PreferredUsername, doc.Name, doc.Inbox, doc.Endpoints.SharedInbox,
		key.ID, key.Owner, key.PublicKeyPEM, icon,
	} {
		if strings.ContainsRune(field, 0) {
			return repo.RemoteActor{}, errors.New("actor document contains a NUL character")
		}
	}

	switch {
	case doc.ID != actorURI:
		return repo.RemoteActor{}, fmt.Errorf("document at %q claims id %q", actorURI, doc.ID)
	case key.Owner != doc.ID:
		return repo.RemoteActor{}, fmt.Errorf("key %q is owned by %q, not %q", key.ID, key.Owner, doc.ID)
	case !strings.HasPrefix(key.ID, doc.ID+"#") || len(key.ID) > egress.MaxURLBytes:
		return repo.RemoteActor{}, fmt.Errorf("key id %q is not a fragment of actor %q", key.ID, doc.ID)
	case doc.PreferredUsername == "" || len(doc.PreferredUsername) > maxUsernameBytes:
		return repo.RemoteActor{}, fmt.Errorf("preferredUsername missing or longer than %d bytes", maxUsernameBytes)
	case len(key.PublicKeyPEM) > maxKeyPEMBytes:
		return repo.RemoteActor{}, fmt.Errorf("publicKeyPem longer than %d bytes", maxKeyPEMBytes)
	}
	// A key Verify would refuse must never be cached: it would be looked up
	// and refused again on every request.
	if _, err := httpsig.ParsePublicKey(key.PublicKeyPEM); err != nil {
		return repo.RemoteActor{}, fmt.Errorf("publicKeyPem: %w", err)
	}
	// The inboxes are where we will POST to later. They are checked now, by
	// the same rule as the fetch, so that nothing unusable is stored.
	if err := f.opts.Egress.CheckURL(doc.Inbox); err != nil {
		return repo.RemoteActor{}, fmt.Errorf("inbox: %w", err)
	}
	if shared := doc.Endpoints.SharedInbox; shared != "" {
		if err := f.opts.Egress.CheckURL(shared); err != nil {
			return repo.RemoteActor{}, fmt.Errorf("sharedInbox: %w", err)
		}
	}

	u, err := url.Parse(doc.ID)
	if err != nil {
		return repo.RemoteActor{}, fmt.Errorf("actor id: %w", err)
	}
	ra := repo.RemoteActor{
		ActorURI:     doc.ID,
		Username:     doc.PreferredUsername,
		Domain:       u.Host,
		InboxURL:     doc.Inbox,
		SharedInbox:  doc.Endpoints.SharedInbox,
		PublicKeyPEM: key.PublicKeyPEM,
		PublicKeyID:  key.ID,
	}
	// Decoration: kept when reasonable, dropped otherwise.
	if len(doc.Name) <= maxDisplayNameBytes {
		ra.DisplayName = doc.Name
	}
	if len(icon) <= egress.MaxURLBytes {
		ra.AvatarURL = icon
	}
	return ra, nil
}
