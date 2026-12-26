package main

import (
	"context"
	"fmt"
	"time"

	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	socialv1 "github.com/kenny0302/plaza/gen/plaza/social/v1"
	"github.com/kenny0302/plaza/pkg/config"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/pkg/grpcsrv"
	"github.com/kenny0302/plaza/pkg/lifecycle"
	"github.com/kenny0302/plaza/pkg/natsbus"
	"github.com/kenny0302/plaza/pkg/pgxdb"
	grpcsvc "github.com/kenny0302/plaza/services/social-svc/internal/adapter/inbound/grpcsvc"
	"github.com/kenny0302/plaza/services/social-svc/internal/adapter/outbound/repo"
	socialcfg "github.com/kenny0302/plaza/services/social-svc/internal/config"
	"github.com/kenny0302/plaza/services/social-svc/internal/usecase"
)

const serviceName = "social-svc"

func main() {
	cfg := config.MustLoad[socialcfg.Config]("PLAZA")
	lifecycle.Run(serviceName, cfg.Env, func(ctx context.Context, app *lifecycle.App) error {
		pool, err := pgxdb.New(ctx, pgxdb.Config{DSN: cfg.PGDSN, MaxConns: 10})
		if err != nil {
			return fmt.Errorf("pg: %w", err)
		}
		app.Defer("pg", pool.Close)

		nc, js, err := natsbus.Connect(natsbus.Config{URL: cfg.NATSURL, Name: serviceName, Timeout: 5 * time.Second})
		if err != nil {
			return fmt.Errorf("nats: %w", err)
		}
		app.Defer("nats", nc.Close)
		if err := events.EnsureStreams(ctx, js); err != nil {
			return err
		}

		followRepo := repo.New(pool)
		svc := usecase.NewService(followRepo, pool, cfg.BaseURL, app.Log)

		server, hs := grpcsrv.New(grpcsrv.Config{EnableReflection: !cfg.IsProd()})
		socialv1.RegisterSocialServiceServer(server, grpcsvc.New(svc))
		hs.SetServingStatus(serviceName, healthv1.HealthCheckResponse_SERVING)

		app.Go("outbox relay", events.NewRelay(pool, js, app.Log).Run)
		app.Go("grpc", func(ctx context.Context) error {
			return grpcsrv.Serve(ctx, server, app.Log, cfg.GRPCAddr)
		})
		return nil
	})
}
