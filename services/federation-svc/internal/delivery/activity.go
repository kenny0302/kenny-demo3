package delivery

import (
	"encoding/json"

	"github.com/kenny0302/plaza/pkg/apub"
	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

// Post visibilities, as carried by events.Post.Visibility.
const (
	visibilityPublic   = "public"
	visibilityUnlisted = "unlisted"
)

// audience returns the addressing of a post with the given visibility,
// following the convention Mastodon established:
//
//	public    to: Public,    cc: followers   (shown on public timelines)
//	unlisted  to: followers, cc: Public      (readable by anyone, but kept
//	                                          off public timelines)
//
// ok is false for every other visibility. Followers-only posts are not
// federated yet, and a visibility this code does not know must not be sent
// out under a guess.
func audience(visibility, followersURL string) (to, cc []string, ok bool) {
	switch visibility {
	case visibilityPublic:
		return []string{apub.PublicCollection}, []string{followersURL}, true
	case visibilityUnlisted:
		return []string{followersURL}, []string{apub.PublicCollection}, true
	default:
		return nil, nil, false
	}
}

// createNote builds the Create{Note} activity for a local post. The result
// depends only on its arguments, so a redelivered event builds the same
// activity again.
//
// NOTE: a reply is sent without inReplyTo. The post only knows its parent's
// row id (reply_to_id); resolving that to the parent's activity id is not
// done yet, so replies federate as top-level notes.
func createNote(ids identity.Local, post repo.LocalPost, to, cc []string) (activityID string, body []byte, err error) {
	actorURI := ids.ActorURI(post.Username)
	activityID = post.ActivityID + "/activity"
	body, err = json.Marshal(apub.Activity{
		Context:   []any{apub.ContextActivityStreams, apub.ContextSecurity},
		ID:        activityID,
		Type:      "Create",
		Actor:     actorURI,
		Published: post.CreatedAt,
		To:        to,
		CC:        cc,
		Object: apub.Note{
			Type:         "Note",
			ID:           post.ActivityID,
			AttributedTo: actorURI,
			Content:      post.Content,
			Published:    post.CreatedAt,
			To:           to,
			CC:           cc,
		},
	})
	return activityID, body, err
}
