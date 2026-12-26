package lifecycle

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/kenny0302/plaza/pkg/config"
)

// trace records the order in which things happen across goroutines.
type trace struct {
	mu     sync.Mutex
	events []string
}

func (t *trace) add(e string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.events = append(t.events, e)
}

func (t *trace) get() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.events)
}

// untilCancelled is a well-behaved process: it blocks until told to stop.
func untilCancelled(tr *trace, name string) func(context.Context) error {
	return func(ctx context.Context) error {
		tr.add(name + " started")
		<-ctx.Done()
		tr.add(name + " stopped")
		return nil
	}
}

func superviseAsync(ctx context.Context, setup func(context.Context, *App) error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- supervise(ctx, &App{Log: zap.NewNop()}, setup) }()
	return done
}

func wait(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("supervise did not return")
		return nil
	}
}

func TestSupervise_CancellationStopsEveryProcessThenReleasesNewestFirst(t *testing.T) {
	tr := &trace{}
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{}, 2)

	done := superviseAsync(ctx, func(_ context.Context, app *App) error {
		app.Defer("pg", func() { tr.add("close pg") })
		app.Defer("nats", func() { tr.add("close nats") })
		for _, name := range []string{"grpc", "relay"} {
			run := untilCancelled(tr, name)
			app.Go(name, func(ctx context.Context) error {
				started <- struct{}{}
				return run(ctx)
			})
		}
		return nil
	})
	<-started
	<-started
	cancel()

	if err := wait(t, done); err != nil {
		t.Fatalf("clean shutdown returned %v", err)
	}
	got := tr.get()
	if len(got) != 6 {
		t.Fatalf("events = %v", got)
	}
	// Both processes have stopped before any resource is released.
	if got[4] != "close nats" || got[5] != "close pg" {
		t.Errorf("release order = %v, want nats then pg, after every process stopped", got[4:])
	}
	for _, want := range []string{"grpc stopped", "relay stopped"} {
		if !slices.Contains(got[:4], want) {
			t.Errorf("%q did not happen before the resources were released: %v", want, got)
		}
	}
}

func TestSupervise_OneProcessFailingStopsTheOthersAndIsReported(t *testing.T) {
	tr := &trace{}
	boom := errors.New("listen :9091: address already in use")

	done := superviseAsync(context.Background(), func(_ context.Context, app *App) error {
		app.Defer("pg", func() { tr.add("close pg") })
		app.Go("relay", untilCancelled(tr, "relay"))
		app.Go("grpc", func(context.Context) error { return boom })
		return nil
	})

	err := wait(t, done)
	if !errors.Is(err, boom) || !strings.HasPrefix(err.Error(), "grpc: ") {
		t.Fatalf("err = %v, want the grpc failure, named", err)
	}
	got := tr.get()
	if !slices.Contains(got, "relay stopped") {
		t.Errorf("the surviving process was not stopped: %v", got)
	}
	if got[len(got)-1] != "close pg" {
		t.Errorf("resources not released last: %v", got)
	}
}

// A consumer whose loop ends without an error is as dead as one that failed;
// the binary must not keep serving without it.
func TestSupervise_ProcessReturningNilEarlyIsAFailure(t *testing.T) {
	tr := &trace{}
	done := superviseAsync(context.Background(), func(_ context.Context, app *App) error {
		app.Go("grpc", untilCancelled(tr, "grpc"))
		app.Go("consumer", func(context.Context) error { return nil })
		return nil
	})

	err := wait(t, done)
	if err == nil || !strings.Contains(err.Error(), "consumer") {
		t.Fatalf("err = %v, want the consumer reported as stopped unexpectedly", err)
	}
	if !slices.Contains(tr.get(), "grpc stopped") {
		t.Error("the other process kept running")
	}
}

func TestSupervise_CancelledErrorOnShutdownIsNotAFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := superviseAsync(ctx, func(_ context.Context, app *App) error {
		app.Go("grpc", func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
		return nil
	})
	<-started
	cancel()

	if err := wait(t, done); err != nil {
		t.Fatalf("shutdown returned %v, want nil", err)
	}
}

func TestSupervise_FailureDuringShutdownIsReported(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := superviseAsync(ctx, func(_ context.Context, app *App) error {
		app.Go("http", func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return errors.New("shutdown timed out")
		})
		return nil
	})
	<-started
	cancel()

	if err := wait(t, done); err == nil {
		t.Fatal("an unclean shutdown was reported as clean")
	}
}

func TestSupervise_SetupFailureReleasesWhatWasOpenedAndStartsNothing(t *testing.T) {
	tr := &trace{}
	boom := errors.New("nats: connection refused")

	err := supervise(context.Background(), &App{Log: zap.NewNop()}, func(_ context.Context, app *App) error {
		app.Defer("pg", func() { tr.add("close pg") })
		app.Go("grpc", untilCancelled(tr, "grpc"))
		return boom
	})

	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the setup failure", err)
	}
	if got := tr.get(); len(got) != 1 || got[0] != "close pg" {
		t.Errorf("events = %v, want only the resource release", got)
	}
}

func TestSupervise_SetupDeclaringNoProcessIsAnError(t *testing.T) {
	err := supervise(context.Background(), &App{Log: zap.NewNop()}, func(context.Context, *App) error { return nil })
	if err == nil {
		t.Fatal("a binary with nothing to run was reported as a clean shutdown")
	}
}

func TestRun_ReturnsSetupError(t *testing.T) {
	boom := errors.New("pg: no such host")
	// An empty endpoint disables tracing, so this needs no collector.
	err := run(context.Background(), "test-svc", Env{}, zap.NewNop(), func(context.Context, *App) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("run = %v, want the setup error", err)
	}
}

// get retries until the server answers.
func get(t *testing.T, url string) *http.Response {
	t.Helper()
	var resp *http.Response
	var err error
	for i := 0; i < 500; i++ {
		if resp, err = http.Get(url); err == nil {
			return resp
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("server never answered: %v", err)
	return nil
}

func TestServeHTTP_ServesUntilCancelledThenShutsDownCleanly(t *testing.T) {
	addr := freeAddr(t)
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ServeHTTP(ctx, srv, zap.NewNop()) }()

	resp := get(t, "http://"+addr+"/")
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Errorf("status = %d", resp.StatusCode)
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatalf("ServeHTTP after cancellation = %v, want nil", err)
	}
}

// A request that outlives the shutdown grace is cut off. That is the server
// doing what it was asked to do, not a failed process: the binary must still
// exit 0 on SIGTERM, as it does when a gRPC call outlives the grace.
func TestServeHTTP_RequestOutlivingTheGraceIsCutOffWithoutFailing(t *testing.T) {
	addr := freeAddr(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		<-release
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveHTTP(ctx, srv, zap.NewNop(), 20*time.Millisecond) }()

	clientDone := make(chan error, 1)
	go func() {
		// Retry until the listener is up; the handler then never answers.
		var err error
		for i := 0; i < 500; i++ {
			var resp *http.Response
			if resp, err = http.Get("http://" + addr + "/"); err == nil {
				_ = resp.Body.Close()
				break
			}
			select {
			case <-entered:
				clientDone <- err
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
		clientDone <- err
	}()
	<-entered

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatalf("ServeHTTP = %v, want nil after forcing the shutdown", err)
	}
	if err := wait(t, clientDone); err == nil {
		t.Error("the stuck request got a response, want its connection closed")
	}
}

func TestServeHTTP_ReportsListenFailure(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	done := make(chan error, 1)
	go func() {
		done <- ServeHTTP(context.Background(), &http.Server{Addr: lis.Addr().String()}, zap.NewNop())
	}()
	if err := wait(t, done); err == nil {
		t.Fatal("ServeHTTP on an occupied port returned nil")
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

// Services embed Env; their existing environment variables must keep working.
func TestEnv_EmbeddedInAServiceConfigReadsTheSameVariables(t *testing.T) {
	type serviceConfig struct {
		Env
		GRPCAddr string `envconfig:"GRPC_ADDR" default:":9091"`
	}
	t.Setenv("PLAZA_LOG_LEVEL", "debug")
	t.Setenv("PLAZA_ENVIRONMENT", "prod")
	t.Setenv("PLAZA_OTEL_EXPORTER_OTLP_ENDPOINT", "collector:4317")
	t.Setenv("PLAZA_OTEL_SAMPLE_RATIO", "0.25")

	cfg, err := config.Load[serviceConfig]("PLAZA")
	if err != nil {
		t.Fatal(err)
	}
	want := Env{LogLevel: "debug", Environment: "prod", OTELEndpoint: "collector:4317", OTELSample: 0.25}
	if cfg.Env != want || cfg.GRPCAddr != ":9091" {
		t.Errorf("cfg = %+v, want Env %+v", cfg, want)
	}
	if !cfg.IsProd() {
		t.Error("IsProd() = false for ENVIRONMENT=prod")
	}
}

func TestEnv_Defaults(t *testing.T) {
	type serviceConfig struct{ Env }
	cfg, err := config.Load[serviceConfig]("PLAZA_LIFECYCLE_TEST")
	if err != nil {
		t.Fatal(err)
	}
	want := Env{LogLevel: "info", Environment: "dev", OTELEndpoint: "localhost:4317", OTELSample: 1.0}
	if cfg.Env != want {
		t.Errorf("defaults = %+v, want %+v", cfg.Env, want)
	}
}
