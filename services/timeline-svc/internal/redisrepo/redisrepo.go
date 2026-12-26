// Package redisrepo is the Redis adapter of usecase.Store: one ZSET per
// timeline, post id as member, usecase.Cursor as score. Key layout follows
// SDD §6.2. Keys, score unit and caps describe data already stored in
// production, so none of them can change without a migration.
package redisrepo

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

// userTTL lets the cached timeline of an actor who stopped posting expire.
const userTTL = 7 * 24 * time.Hour

type Repo struct {
	rc      *redis.Client
	homeCap int64
}

// New returns a store on rc whose home timelines keep homeCap entries.
func New(rc *redis.Client, homeCap int64) *Repo {
	return &Repo{rc: rc, homeCap: homeCap}
}

var errInvalidTimeline = errors.New("redisrepo: invalid timeline")

func key(tl usecase.Timeline) (string, error) {
	switch tl.Kind() {
	case usecase.KindHome:
		return fmt.Sprintf("tl:home:%d", tl.ID()), nil
	case usecase.KindUser:
		return fmt.Sprintf("tl:user:%d", tl.ID()), nil
	case usecase.KindPublic:
		return "tl:public:local", nil
	default:
		return "", errInvalidTimeline
	}
}

// Add sends everything in one pipeline, so that fanning a post out to many
// homes is a single round-trip.
func (r *Repo) Add(ctx context.Context, e usecase.Entry, to ...usecase.Timeline) error {
	if len(to) == 0 {
		return nil
	}
	pipe := r.rc.Pipeline()
	z := redis.Z{Score: float64(e.At), Member: e.PostID}
	for _, tl := range to {
		k, err := key(tl)
		if err != nil {
			return err
		}
		pipe.ZAdd(ctx, k, z)
		pipe.ZRemRangeByRank(ctx, k, 0, -(tl.Cap(r.homeCap) + 1))
		if tl.Kind() == usecase.KindUser {
			pipe.Expire(ctx, k, userTTL)
		}
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (r *Repo) Range(ctx context.Context, tl usecase.Timeline, before usecase.Cursor, limit int) ([]usecase.Entry, error) {
	k, err := key(tl)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, nil // go-redis reads a zero Count as "no limit"
	}
	maxScore := "+inf"
	if before != usecase.Newest {
		maxScore = "(" + strconv.FormatInt(int64(before), 10) // exclusive
	}
	opt := &redis.ZRangeBy{Min: "-inf", Max: maxScore, Count: int64(limit)}
	members, err := r.rc.ZRevRangeByScoreWithScores(ctx, k, opt).Result()
	if err != nil {
		return nil, err
	}
	out := make([]usecase.Entry, 0, len(members))
	for _, m := range members {
		s, _ := m.Member.(string)
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			continue
		}
		out = append(out, usecase.Entry{PostID: id, At: usecase.Cursor(m.Score)})
	}
	return out, nil
}
