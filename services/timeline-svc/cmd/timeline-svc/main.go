package main

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	socialv1 "github.com/kenny0302/plaza/gen/plaza/social/v1"
	timelinev1 "github.com/kenny0302/plaza/gen/plaza/timeline/v1"
	"github.com/kenny0302/plaza/pkg/config"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/pkg/grpccli"
	"github.com/kenny0302/plaza/pkg/grpcsrv"
	"github.com/kenny0302/plaza/pkg/lifecycle"
	"github.com/kenny0302/plaza/pkg/natsbus"
	"github.com/kenny0302/plaza/pkg/rediscli"
	grpcsvc "github.com/kenny0302/plaza/services/timeline-svc/internal/adapter/inbound/grpcsvc"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/adapter/inbound/natsconsumer"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/adapter/outbound/grpcclient"
	tcfg "github.com/kenny0302/plaza/services/timeline-svc/internal/config"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/redisrepo"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

const serviceName = "timeline-svc"

func main() {
	cfg := config.MustLoad[tcfg.Config]("PLAZA")
	lifecycle.Run(serviceName, cfg.Env, func(ctx context.Context, app *lifecycle.App) error {
		rc, err := rediscli.New(ctx, rediscli.Config{Addr: cfg.RedisAddr, PoolSize: 20})
		if err != nil {
			return fmt.Errorf("redis: %w", err)
		}
		app.Defer("redis", func() { _ = rc.Close() })

		nc, js, err := natsbus.Connect(natsbus.Config{URL: cfg.NATSURL, Name: serviceName, Timeout: 5 * time.Second})
		if err != nil {
			return fmt.Errorf("nats: %w", err)
		}
		app.Defer("nats", nc.Close)
		if err := events.EnsureStreams(ctx, js); err != nil {
			return err
		}

		dial := func(name, addr string) (*grpc.ClientConn, error) {
			conn, err := grpccli.Dial(addr)
			if err != nil {
				return nil, fmt.Errorf("dial %s: %w", name, err)
			}
			app.Defer(name+" conn", func() { _ = conn.Close() })
			return conn, nil
		}
		socialConn, err := dial("social", cfg.SocialSvcAddr)
		if err != nil {
			return err
		}
		postConn, err := dial("post", cfg.PostSvcAddr)
		if err != nil {
			return err
		}

		svc := usecase.NewService(
			redisrepo.New(rc, cfg.HomeCapSize),
			grpcclient.NewFollowers(socialv1.NewSocialServiceClient(socialConn)),
			grpcclient.NewPosts(postv1.NewPostServiceClient(postConn)),
		)

		server, hs := grpcsrv.New(grpcsrv.Config{EnableReflection: !cfg.IsProd()})
		timelinev1.RegisterTimelineServiceServer(server, grpcsvc.New(svc))
		hs.SetServingStatus(serviceName, healthv1.HealthCheckResponse_SERVING)

		eventRouter := events.NewRouter(app.Log)
		natsconsumer.Register(eventRouter, svc)

		app.Go("event consumer", func(ctx context.Context) error {
			return eventRouter.Run(ctx, js, natsconsumer.Subscription)
		})
		app.Go("grpc", func(ctx context.Context) error {
			return grpcsrv.Serve(ctx, server, app.Log, cfg.GRPCAddr)
		})
		return nil
	})
}
