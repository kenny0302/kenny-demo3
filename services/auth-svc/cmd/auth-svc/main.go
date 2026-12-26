package main

import (
	"context"
	"fmt"

	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	authv1 "github.com/kenny0302/plaza/gen/plaza/auth/v1"
	"github.com/kenny0302/plaza/pkg/config"
	"github.com/kenny0302/plaza/pkg/grpcsrv"
	"github.com/kenny0302/plaza/pkg/lifecycle"
	"github.com/kenny0302/plaza/pkg/pgxdb"
	"github.com/kenny0302/plaza/pkg/rediscli"
	grpcsvc "github.com/kenny0302/plaza/services/auth-svc/internal/adapter/inbound/grpcsvc"
	"github.com/kenny0302/plaza/services/auth-svc/internal/adapter/outbound/jwtsigner"
	"github.com/kenny0302/plaza/services/auth-svc/internal/adapter/outbound/repo"
	authcfg "github.com/kenny0302/plaza/services/auth-svc/internal/config"
	"github.com/kenny0302/plaza/services/auth-svc/internal/usecase"
)

const serviceName = "auth-svc"

func main() {
	cfg := config.MustLoad[authcfg.Config]("PLAZA")
	lifecycle.Run(serviceName, cfg.Env, func(ctx context.Context, app *lifecycle.App) error {
		pool, err := pgxdb.New(ctx, pgxdb.Config{DSN: cfg.PGDSN, MaxConns: 10, MinConns: 2})
		if err != nil {
			return fmt.Errorf("pg: %w", err)
		}
		app.Defer("pg", pool.Close)

		rc, err := rediscli.New(ctx, rediscli.Config{Addr: cfg.RedisAddr})
		if err != nil {
			return fmt.Errorf("redis: %w", err)
		}
		app.Defer("redis", func() { _ = rc.Close() })

		signer := jwtsigner.New(cfg.JWTSecret, cfg.Issuer, cfg.AccessTTL, cfg.RefreshTTL, rc)
		accountRepo := repo.New(pool)
		svc := usecase.NewService(accountRepo, signer, cfg.AccessTTL, cfg.DevAuthEnabled, app.Log)

		server, hs := grpcsrv.New(grpcsrv.Config{EnableReflection: !cfg.IsProd()})
		authv1.RegisterAuthServiceServer(server, grpcsvc.New(svc))
		hs.SetServingStatus(serviceName, healthv1.HealthCheckResponse_SERVING)

		if cfg.DevAuthEnabled {
			app.Log.Warn("AUTH_DEV_ENABLED is on — disable in prod")
		}
		app.Go("grpc", func(ctx context.Context) error {
			return grpcsrv.Serve(ctx, server, app.Log, cfg.GRPCAddr)
		})
		return nil
	})
}
