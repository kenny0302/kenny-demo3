package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/kenny0302/plaza/pkg/config"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/pkg/lifecycle"
	"github.com/kenny0302/plaza/pkg/natsbus"
	"github.com/kenny0302/plaza/pkg/pgxdb"
	fedcfg "github.com/kenny0302/plaza/services/federation-svc/internal/config"
	"github.com/kenny0302/plaza/services/federation-svc/internal/delivery"
	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
	"github.com/kenny0302/plaza/services/federation-svc/internal/handler"
	"github.com/kenny0302/plaza/services/federation-svc/internal/identity"
	"github.com/kenny0302/plaza/services/federation-svc/internal/inbound"
	"github.com/kenny0302/plaza/services/federation-svc/internal/remotefetch"
	"github.com/kenny0302/plaza/services/federation-svc/internal/repo"
)

const serviceName = "federation-svc"

func main() {
	cfg := config.MustLoad[fedcfg.Config]("PLAZA")
	lifecycle.Run(serviceName, cfg.Env, func(ctx context.Context, app *lifecycle.App) error {
		if err := cfg.Validate(); err != nil {
			return fmt.Errorf("config: %w", err)
		}
		pool, err := pgxdb.New(ctx, pgxdb.Config{DSN: cfg.PGDSN, MaxConns: 20, MinConns: 2})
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

		ids, err := identity.New(cfg.BaseURL, cfg.Domain)
		if err != nil {
			return fmt.Errorf("identity: %w", err)
		}
		r := repo.New(pool)
		// One policy and one transport for everything federation-svc sends
		// out: actor fetches and deliveries both go to URLs remote servers
		// chose, and both must stay off our own network.
		policy := egress.Policy{AllowInsecure: cfg.FetchAllowInsecure}
		remote := policy.Transport()
		fetcher := remotefetch.New(remote, remotefetch.Options{UserAgent: cfg.UserAgent, Egress: policy})
		if cfg.FetchAllowInsecure {
			app.Log.Warn("FED_FETCH_ALLOW_INSECURE is on: actor fetches and deliveries may use plain http and reach private addresses; disable in prod")
		}

		publish := func(ctx context.Context, evt events.Event) error {
			// Detached from the request: a client hanging up must not lose an
			// activity that already passed verification.
			pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			return events.Publish(pctx, js, evt)
		}

		actorH := handler.NewActorHandler(r, ids)
		inboxH := handler.NewInboxHandler(inbound.New(inbound.Config{
			Store:     r,
			Directory: fetcher,
			Publish:   publish,
			Hosts:     ids.Hosts(),
			Log:       app.Log,
		}), app.Log)

		router := chi.NewRouter()
		router.Use(chimw.RequestID)
		router.Use(chimw.RealIP)
		router.Use(chimw.Recoverer)
		router.Get("/.well-known/webfinger", actorH.WebFinger)
		router.Get("/users/{name}", actorH.Actor)
		router.Post("/inbox", inboxH.Handle)
		router.Post("/users/{name}/inbox", inboxH.Handle)
		router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})

		server := &http.Server{
			Addr: cfg.HTTPAddr,
			Handler: otelhttp.NewHandler(router, "federation-svc",
				otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
					return r.Method + " " + r.URL.Path
				}),
			),
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       120 * time.Second,
		}

		eventRouter := events.NewRouter(app.Log)
		delivery.NewEnqueuer(r, ids, policy, app.Log).Register(eventRouter)
		worker := delivery.NewWorker(r, ids, remote, delivery.WorkerConfig{
			UserAgent:   cfg.UserAgent,
			MaxAttempts: cfg.DeliveryMaxAttempt,
			PollEvery:   cfg.DeliveryPollEvery,
			Timeout:     cfg.DeliveryTimeout,
		}, app.Log)

		app.Go("http", func(ctx context.Context) error {
			return lifecycle.ServeHTTP(ctx, server, app.Log)
		})
		app.Go("event consumer", func(ctx context.Context) error {
			return eventRouter.Run(ctx, js, delivery.Subscription)
		})
		app.Go("delivery worker", func(ctx context.Context) error {
			return worker.Run(ctx, cfg.DeliveryWorkers)
		})
		return nil
	})
}
