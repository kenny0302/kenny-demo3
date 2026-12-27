package usecase

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/services/social-svc/internal/adapter/outbound/repo"
	"github.com/kenny0302/plaza/services/social-svc/internal/domain"
)

type Service struct {
	repo    *repo.FollowRepo
	pool    *pgxpool.Pool
	baseURL string
	log     *zap.Logger
}

func NewService(r *repo.FollowRepo, pool *pgxpool.Pool, baseURL string, log *zap.Logger) *Service {
	return &Service{repo: r, pool: pool, baseURL: baseURL, log: log}
}

type FollowResult struct {
	State      string
	ActivityID string
}

func (s *Service) Follow(ctx context.Context, followerID int64, followeeKind string, followeeID int64) (FollowResult, error) {
	if !domain.ValidKind(followeeKind) {
		return FollowResult{}, domain.ErrInvalidKind
	}
	if followeeKind == domain.KindLocal && followeeID == followerID {
		return FollowResult{}, domain.ErrSelfFollow
	}

	activityID := fmt.Sprintf("%s/follows/%s", s.baseURL, ulid.Make().String())
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return FollowResult{}, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	saved, err := s.repo.UpsertInTx(ctx, tx, repo.Follow{
		FollowerKind: domain.KindLocal,
		FollowerID:   followerID,
		FolloweeKind: followeeKind,
		FolloweeID:   followeeID,
		ActivityID:   activityID,
	})
	if err != nil {
		return FollowResult{}, err
	}

	if err := events.Emit(ctx, tx, &events.Followed{
		FollowerKind: domain.KindLocal,
		FollowerID:   followerID,
		FolloweeKind: followeeKind,
		FolloweeID:   followeeID,
		State:        saved.State,
		ActivityID:   saved.ActivityID,
	}); err != nil {
		return FollowResult{}, fmt.Errorf("emit: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return FollowResult{}, fmt.Errorf("commit: %w", err)
	}
	s.log.Info("follow",
		zap.Int64("follower", followerID),
		zap.String("kind", followeeKind),
		zap.Int64("followee", followeeID),
		zap.String("state", saved.State),
	)
	return FollowResult{State: saved.State, ActivityID: saved.ActivityID}, nil
}

func (s *Service) Unfollow(ctx context.Context, followerID int64, followeeKind string, followeeID int64) error {
	if !domain.ValidKind(followeeKind) {
		return domain.ErrInvalidKind
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := s.repo.DeleteInTx(ctx, tx, domain.KindLocal, followerID, followeeKind, followeeID); err != nil {
		if errors.Is(err, domain.ErrFollowNotFound) {
			_ = tx.Rollback(ctx)
			return nil // idempotent
		}
		return err
	}
	if err := events.Emit(ctx, tx, &events.Unfollowed{
		FollowerID:   followerID,
		FolloweeKind: followeeKind,
		FolloweeID:   followeeID,
	}); err != nil {
		return fmt.Errorf("emit: %w", err)
	}
	return tx.Commit(ctx)
}

func (s *Service) IsFollowing(ctx context.Context, followerID int64, followeeKind string, followeeID int64) (following bool, state string, err error) {
	if !domain.ValidKind(followeeKind) {
		return false, "", domain.ErrInvalidKind
	}
	return s.repo.IsFollowing(ctx, followerID, followeeKind, followeeID)
}

func (s *Service) ListFollowerAccountIDs(ctx context.Context, followeeKind string, followeeID int64) ([]int64, error) {
	if !domain.ValidKind(followeeKind) {
		return nil, domain.ErrInvalidKind
	}
	return s.repo.ListAcceptedLocalFollowerIDs(ctx, followeeKind, followeeID)
}

func (s *Service) ListFollowingAccountIDs(ctx context.Context, followerID int64) ([]int64, error) {
	return s.repo.ListAcceptedLocalFolloweeIDs(ctx, followerID)
}
