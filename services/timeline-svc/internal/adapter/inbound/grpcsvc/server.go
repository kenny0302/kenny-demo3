// Package grpcsvc is the gRPC adapter of the timeline use case. It only
// translates: requests into usecase.PageRequest, pages into responses, errors
// into status codes. What a limit or a cursor means is the use case's to say.
package grpcsvc

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	timelinev1 "github.com/kenny0302/plaza/gen/plaza/timeline/v1"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

type Server struct {
	timelinev1.UnimplementedTimelineServiceServer
	svc *usecase.Service
}

func New(svc *usecase.Service) *Server { return &Server{svc: svc} }

func (s *Server) GetHome(ctx context.Context, req *timelinev1.GetHomeRequest) (*timelinev1.GetHomeResponse, error) {
	p, err := read(ctx, req, func(r usecase.PageRequest) (usecase.Page, error) {
		return s.svc.GetHome(ctx, req.GetAccountId(), r)
	})
	if err != nil {
		return nil, err
	}
	return &timelinev1.GetHomeResponse{Posts: p.posts, HasMore: p.hasMore, NextCursor: p.nextCursor}, nil
}

func (s *Server) GetUser(ctx context.Context, req *timelinev1.GetUserRequest) (*timelinev1.GetUserResponse, error) {
	p, err := read(ctx, req, func(r usecase.PageRequest) (usecase.Page, error) {
		return s.svc.GetUser(ctx, req.GetAccountId(), r)
	})
	if err != nil {
		return nil, err
	}
	return &timelinev1.GetUserResponse{Posts: p.posts, HasMore: p.hasMore, NextCursor: p.nextCursor}, nil
}

func (s *Server) GetPublic(ctx context.Context, req *timelinev1.GetPublicRequest) (*timelinev1.GetPublicResponse, error) {
	p, err := read(ctx, req, func(r usecase.PageRequest) (usecase.Page, error) {
		return s.svc.GetPublic(ctx, r)
	})
	if err != nil {
		return nil, err
	}
	return &timelinev1.GetPublicResponse{Posts: p.posts, HasMore: p.hasMore, NextCursor: p.nextCursor}, nil
}

// pageRequest is what the three request messages have in common.
type pageRequest interface {
	GetLimit() int64
	GetBefore() *timestamppb.Timestamp
}

// page is what the three response messages have in common.
type page struct {
	posts      []*postv1.Post
	hasMore    bool
	nextCursor *timestamppb.Timestamp
}

// read is the one path all three RPCs take.
func read(ctx context.Context, req pageRequest, get func(usecase.PageRequest) (usecase.Page, error)) (page, error) {
	var before time.Time
	if req.GetBefore() != nil {
		before = req.GetBefore().AsTime()
	}
	p, err := get(usecase.PageRequest{Limit: req.GetLimit(), Before: before})
	if err != nil {
		return page{}, statusOf(ctx, err)
	}
	out := page{posts: p.Posts, hasMore: p.HasMore}
	if !p.NextCursor.IsZero() {
		out.nextCursor = timestamppb.New(p.NextCursor)
	}
	return out, nil
}

// statusOf picks the status code that tells a caller what to do next: fix the
// request, give up waiting, try again later, or report a bug.
func statusOf(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, usecase.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case ctx.Err() != nil:
		// The caller went away or ran out of time. Whatever failed below
		// failed because of that, so it is not an outage.
		return status.FromContextError(ctx.Err()).Err()
	case errors.Is(err, usecase.ErrUnavailable):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
