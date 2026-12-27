// cmd/smoketest validates that the local dev stack (PG, Redis, NATS,
// OTel Collector) is wired up correctly. Run `make up` then `make smoke`.
//
// It is intentionally noisy: every dependency emits an info log on success so
// a partial failure is immediately obvious. The smoketest also declares the
// JetStream streams (PLAZA_EVENTS and PLAZA_FEDERATION) through
// events.EnsureStreams, the same call every service makes at startup.
package main

import (
	"context"
	"fmt"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/config"
	"github.com/kenny0302/plaza/pkg/events"
	"github.com/kenny0302/plaza/pkg/logger"
	"github.com/kenny0302/plaza/pkg/natsbus"
	"github.com/kenny0302/plaza/pkg/pgxdb"
	"github.com/kenny0302/plaza/pkg/rediscli"
	"github.com/kenny0302/plaza/pkg/telemetry"
)

type smokeConfig struct {
	LogLevel     string  `envconfig:"LOG_LEVEL" default:"info"`
	Environment  string  `envconfig:"ENVIRONMENT" default:"dev"`
	OTELEndpoint string  `envconfig:"OTEL_EXPORTER_OTLP_ENDPOINT" default:"localhost:4317"`
	OTELSample   float64 `envconfig:"OTEL_SAMPLE_RATIO" default:"1.0"`
	PGDSN        string  `envconfig:"PG_DSN" default:"postgres://plaza:plaza@localhost:5432/plaza?sslmode=disable"`
	RedisAddr    string  `envconfig:"REDIS_ADDR" default:"localhost:6379"`
	NATSURL      string  `envconfig:"NATS_URL" default:"nats://localhost:4222"`
}

const serviceName = "smoketest"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	cfg := config.MustLoad[smokeConfig]("PLAZA")

	lg := logger.New(serviceName, cfg.LogLevel)
	defer func() { _ = lg.Sync() }()

	lg.Info("smoketest starting",
		zap.String("env", cfg.Environment),
		zap.String("otel_endpoint", cfg.OTELEndpoint),
	)

	shutdownTelemetry, err := telemetry.Init(ctx, telemetry.Config{
		ServiceName:    serviceName,
		ServiceVersion: "0.1.0",
		Environment:    cfg.Environment,
		Endpoint:       cfg.OTELEndpoint,
		SampleRatio:    cfg.OTELSample,
	})
	if err != nil {
		lg.Fatal("init telemetry", zap.Error(err))
	}
	defer func() {
		shutdownCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = shutdownTelemetry(shutdownCtx)
	}()
	lg.Info("telemetry ok")

	pool, err := pgxdb.New(ctx, pgxdb.Config{DSN: cfg.PGDSN, MaxConns: 5, MinConns: 1})
	if err != nil {
		lg.Fatal("pg", zap.Error(err))
	}
	defer pool.Close()
	var pgVer string
	if err := pool.QueryRow(ctx, "select version()").Scan(&pgVer); err != nil {
		lg.Fatal("pg query", zap.Error(err))
	}
	lg.Info("pg ok", zap.String("server_version", short(pgVer, 60)))

	rc, err := rediscli.New(ctx, rediscli.Config{Addr: cfg.RedisAddr, PoolSize: 10})
	if err != nil {
		lg.Fatal("redis", zap.Error(err))
	}
	defer func() { _ = rc.Close() }()
	pong, _ := rc.Ping(ctx).Result()
	lg.Info("redis ok", zap.String("pong", pong))

	nc, js, err := natsbus.Connect(natsbus.Config{
		URL:     cfg.NATSURL,
		Name:    serviceName,
		Timeout: 5 * time.Second,
	})
	if err != nil {
		lg.Fatal("nats", zap.Error(err))
	}
	defer nc.Close()
	lg.Info("nats ok", zap.String("server", nc.ConnectedUrl()))

	if err := events.EnsureStreams(ctx, js); err != nil {
		lg.Fatal("ensure streams", zap.Error(err))
	}
	stream, err := js.Stream(ctx, events.StreamEvents)
	if err != nil {
		lg.Fatal("lookup stream", zap.Error(err))
	}
	info, err := stream.Info(ctx)
	if err != nil {
		lg.Fatal("stream info", zap.Error(err))
	}
	lg.Info("jetstream stream ready",
		zap.String("name", info.Config.Name),
		zap.Strings("subjects", info.Config.Subjects),
		zap.Uint64("messages", info.State.Msgs),
	)

	lg.Info("smoketest: all systems green ✓")
	fmt.Println("OK")
}

func short(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
