package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"

	authv1 "github.com/kenny0302/plaza/gen/plaza/auth/v1"
	postv1 "github.com/kenny0302/plaza/gen/plaza/post/v1"
	socialv1 "github.com/kenny0302/plaza/gen/plaza/social/v1"
	timelinev1 "github.com/kenny0302/plaza/gen/plaza/timeline/v1"
	"github.com/kenny0302/plaza/pkg/config"
	"github.com/kenny0302/plaza/pkg/grpccli"
	"github.com/kenny0302/plaza/pkg/lifecycle"
	gwcfg "github.com/kenny0302/plaza/services/api-gateway/internal/config"
	"github.com/kenny0302/plaza/services/api-gateway/internal/handler"
	"github.com/kenny0302/plaza/services/api-gateway/internal/oauth"
)

const serviceName = "api-gateway"

func main() {
	cfg := config.MustLoad[gwcfg.Config]("PLAZA")
	lifecycle.Run(serviceName, cfg.Env, func(_ context.Context, app *lifecycle.App) error {
		dial := func(name, addr string) (*grpc.ClientConn, error) {
			conn, err := grpccli.Dial(addr)
			if err != nil {
				return nil, fmt.Errorf("dial %s: %w", name, err)
			}
			app.Defer(name+" conn", func() { _ = conn.Close() })
			return conn, nil
		}
		authConn, err := dial("auth", cfg.AuthSvcAddr)
		if err != nil {
			return err
		}
		postConn, err := dial("post", cfg.PostSvcAddr)
		if err != nil {
			return err
		}
		socialConn, err := dial("social", cfg.SocialSvcAddr)
		if err != nil {
			return err
		}
		timelineConn, err := dial("timeline", cfg.TimelineSvcAddr)
		if err != nil {
			return err
		}

		g := oauth.NewGoogle(cfg.GoogleClientID, cfg.GoogleClientSecret, cfg.GoogleRedirectURL)
		if g.Enabled() {
			app.Log.Info("Google OAuth enabled", zap.String("redirect", cfg.GoogleRedirectURL))
		}
		if cfg.DevAuthEnabled {
			app.Log.Warn("AUTH_DEV_ENABLED is on — disable in prod")
		}

		r := handler.NewRouter(handler.Deps{
			JWTSecret: []byte(cfg.JWTSecret),
			Issuer:    cfg.Issuer,
			Auth:      handler.NewAuthHandler(authv1.NewAuthServiceClient(authConn), g, cfg.DevAuthEnabled, cfg.BaseURL),
			Posts:     handler.NewPostHandler(postv1.NewPostServiceClient(postConn)),
			Social:    handler.NewSocialHandler(socialv1.NewSocialServiceClient(socialConn)),
			Timeline:  handler.NewTimelineHandler(timelinev1.NewTimelineServiceClient(timelineConn)),
		})

		srv := &http.Server{
			Addr:              cfg.HTTPAddr,
			Handler:           r,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
		app.Go("http", func(ctx context.Context) error {
			return lifecycle.ServeHTTP(ctx, srv, app.Log)
		})
		return nil
	})
}
