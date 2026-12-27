// Package lifecycle is how every Plaza binary starts, runs and stops.
//
// A binary's main loads its config and calls Run with a setup function. Setup
// opens resources, registering how to release them with Defer, and declares
// the long-running processes with Go. Run owns the rest:
//
//   - the logger and telemetry (traces and metrics), including flushing
//     both on exit;
//   - SIGINT/SIGTERM turning into context cancellation;
//   - starting the processes once setup has succeeded;
//   - stopping everything when one process stops, for any reason, so a binary
//     never keeps running with a dead consumer or a dead listener;
//   - waiting for every process before releasing resources, newest first;
//   - a non-zero exit status when setup or a process failed.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/logger"
	"github.com/kenny0302/plaza/pkg/telemetry"
)

// version is reported in telemetry as the service version.
const version = "0.1.0"

// Env is the configuration every binary shares. Embed it in the service's
// config struct; envconfig reads the fields at the top level.
type Env struct {
	LogLevel     string  `envconfig:"LOG_LEVEL" default:"info"`
	Environment  string  `envconfig:"ENVIRONMENT" default:"dev"`
	OTELEndpoint string  `envconfig:"OTEL_EXPORTER_OTLP_ENDPOINT" default:"localhost:4317"`
	OTELSample   float64 `envconfig:"OTEL_SAMPLE_RATIO" default:"1.0"`
}

// IsProd reports whether the binary runs in production.
func (e Env) IsProd() bool { return e.Environment == "prod" }

// App is what a binary's setup function uses to declare its processes and
// resources. It is only valid during setup.
type App struct {
	// Log is the binary's logger, tagged with its name.
	Log *zap.Logger

	procs  []process
	closes []closer
}

type process struct {
	name string
	run  func(context.Context) error
}

type closer struct {
	name  string
	close func()
}

// Go declares a long-running process, started after setup returns nil. run
// must block until its context is cancelled and then return. Returning
// earlier, with or without an error, stops the whole binary.
func (a *App) Go(name string, run func(ctx context.Context) error) {
	a.procs = append(a.procs, process{name: name, run: run})
}

// Defer registers a release function for a resource opened during setup. The
// functions run newest first, after every process has returned, and also when
// setup fails.
func (a *App) Defer(name string, release func()) {
	a.closes = append(a.closes, closer{name: name, close: release})
}

// Run is the body of main for the binary called name. It returns only by
// exiting the process: status 0 after a clean shutdown on SIGINT/SIGTERM,
// status 1 if setup or a process failed.
func Run(name string, env Env, setup func(ctx context.Context, app *App) error) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	log := logger.New(name, env.LogLevel)

	err := run(ctx, name, env, log, setup)
	stop()
	_ = log.Sync()
	if err != nil {
		os.Exit(1)
	}
}

func run(ctx context.Context, name string, env Env, log *zap.Logger, setup func(context.Context, *App) error) error {
	shutdownTelemetry, err := telemetry.Init(ctx, telemetry.Config{
		ServiceName:    name,
		ServiceVersion: version,
		Environment:    env.Environment,
		Endpoint:       env.OTELEndpoint,
		SampleRatio:    env.OTELSample,
	})
	if err != nil {
		log.Error("init telemetry", zap.Error(err))
		return err
	}

	app := &App{Log: log}
	app.Defer("telemetry", func() {
		// The run context is already cancelled by now; flushing needs its own.
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTelemetry(c); err != nil {
			log.Warn("flush telemetry", zap.Error(err))
		}
	})

	err = supervise(ctx, app, setup)
	if err != nil {
		log.Error("stopped with error", zap.Error(err))
	} else {
		log.Info("stopped")
	}
	return err
}

// supervise runs setup, then the declared processes, then the release
// functions. It returns the first failure, or nil after a clean shutdown.
func supervise(ctx context.Context, app *App, setup func(context.Context, *App) error) (err error) {
	defer func() {
		for i := len(app.closes) - 1; i >= 0; i-- {
			app.closes[i].close()
			app.Log.Debug("released", zap.String("resource", app.closes[i].name))
		}
	}()

	if err := setup(ctx, app); err != nil {
		return fmt.Errorf("setup: %w", err)
	}
	if len(app.procs) == 0 {
		return errors.New("setup declared no process")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
	)
	for _, p := range app.procs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := p.run(ctx)
			// Returning because we were told to stop is the clean path,
			// whatever the process chose to return on the way out.
			if ctx.Err() != nil && (err == nil || errors.Is(err, context.Canceled)) {
				return
			}
			if err == nil {
				err = errors.New("stopped unexpectedly")
			}
			once.Do(func() { first = fmt.Errorf("%s: %w", p.name, err) })
			cancel()
		}()
	}
	wg.Wait()
	return first
}

// httpShutdownGrace is how long in-flight HTTP requests get to finish once
// shutdown starts, the same as grpcsrv.Serve gives gRPC calls.
const httpShutdownGrace = 10 * time.Second

// ServeHTTP runs srv until ctx is cancelled, then shuts it down gracefully and
// returns nil. Requests still running after 10 seconds are cut off; that is
// logged but is not a failure, exactly as for gRPC. It returns an error only
// if listening or serving fails. Use it as a process:
//
//	app.Go("http", func(ctx context.Context) error { return lifecycle.ServeHTTP(ctx, srv, app.Log) })
func ServeHTTP(ctx context.Context, srv *http.Server, log *zap.Logger) error {
	return serveHTTP(ctx, srv, log, httpShutdownGrace)
}

func serveHTTP(ctx context.Context, srv *http.Server, log *zap.Logger, grace time.Duration) error {
	lis, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", srv.Addr, err)
	}
	errCh := make(chan error, 1)
	go func() {
		log.Info("http server listening", zap.String("addr", lis.Addr().String()))
		errCh <- srv.Serve(lis)
	}()
	select {
	case err := <-errCh:
		return fmt.Errorf("serve %s: %w", srv.Addr, err)
	case <-ctx.Done():
		log.Info("http graceful shutdown")
		c, cancel := context.WithTimeout(context.Background(), grace)
		defer cancel()
		if err := srv.Shutdown(c); err != nil {
			log.Warn("http graceful shutdown timed out — forcing", zap.Error(err))
			_ = srv.Close()
		}
		return nil
	}
}
