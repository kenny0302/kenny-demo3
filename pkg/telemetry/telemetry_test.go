package telemetry

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	colmetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/grpc"
)

// collector is an OTLP/gRPC endpoint that keeps what it is sent.
type collector struct {
	colmetricpb.UnimplementedMetricsServiceServer
	coltracepb.UnimplementedTraceServiceServer

	addr string

	mu      sync.Mutex
	metrics map[string]map[string]string // metric name -> resource attributes it came with
	routes  map[string]int               // http.route of each HTTP server sample ("" when absent)
	sums    map[string]int64             // metric name -> last integer sum
	spans   map[string]map[string]string // span name -> resource attributes
}

func attrs(kvs []*commonpb.KeyValue) map[string]string {
	out := map[string]string{}
	for _, kv := range kvs {
		out[kv.GetKey()] = kv.GetValue().GetStringValue()
	}
	return out
}

func (c *collector) Export(_ context.Context, req *colmetricpb.ExportMetricsServiceRequest) (*colmetricpb.ExportMetricsServiceResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rm := range req.GetResourceMetrics() {
		res := attrs(rm.GetResource().GetAttributes())
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				c.metrics[m.GetName()] = res
				for _, dp := range m.GetSum().GetDataPoints() {
					c.sums[m.GetName()] = dp.GetAsInt()
				}
				if m.GetName() == "http.server.request.duration" {
					for _, dp := range m.GetHistogram().GetDataPoints() {
						c.routes[attrs(dp.GetAttributes())["http.route"]] += int(dp.GetCount())
					}
				}
			}
		}
	}
	return &colmetricpb.ExportMetricsServiceResponse{}, nil
}

// traceService gives the collector a second Export, for spans.
type traceService struct{ *collector }

func (c *collector) exportSpans(req *coltracepb.ExportTraceServiceRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rs := range req.GetResourceSpans() {
		res := attrs(rs.GetResource().GetAttributes())
		for _, ss := range rs.GetScopeSpans() {
			for _, s := range ss.GetSpans() {
				c.spans[s.GetName()] = res
			}
		}
	}
}

func (t traceService) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	t.exportSpans(req)
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

func startCollector(t *testing.T) *collector {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	c := &collector{
		addr:    lis.Addr().String(),
		metrics: map[string]map[string]string{},
		routes:  map[string]int{},
		sums:    map[string]int64{},
		spans:   map[string]map[string]string{},
	}
	srv := grpc.NewServer()
	colmetricpb.RegisterMetricsServiceServer(srv, c)
	coltracepb.RegisterTraceServiceServer(srv, traceService{c})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return c
}

func initFor(t *testing.T, endpoint string) func(context.Context) error {
	t.Helper()
	shutdown, err := Init(context.Background(), Config{
		ServiceName:    "post-svc",
		ServiceVersion: "1.2.3",
		Environment:    "dev",
		Endpoint:       endpoint,
		SampleRatio:    1,
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	return shutdown
}

func shutdownWithin(t *testing.T, shutdown func(context.Context) error, d time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return shutdown(ctx)
}

// What any code records through the global meter and tracer reaches the
// endpoint, described as coming from this service, and shutdown flushes it
// without waiting for the next export interval.
func TestInit_SendsMetricsAndSpansRecordedThroughTheGlobalProviders(t *testing.T) {
	col := startCollector(t)
	shutdown := initFor(t, col.addr)

	requests, err := otel.Meter("plaza/test").Int64Counter("plaza.test.requests")
	if err != nil {
		t.Fatalf("counter: %v", err)
	}
	requests.Add(context.Background(), 3)
	_, span := otel.Tracer("plaza/test").Start(context.Background(), "handle request")
	span.End()

	if err := shutdownWithin(t, shutdown, 10*time.Second); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	col.mu.Lock()
	defer col.mu.Unlock()

	res, ok := col.metrics["plaza.test.requests"]
	if !ok {
		t.Fatalf("the counter never reached the endpoint; got metrics %v", names(col.metrics))
	}
	if got := col.sums["plaza.test.requests"]; got != 3 {
		t.Errorf("counter value = %d, want 3", got)
	}
	for key, want := range map[string]string{
		"service.name":                "post-svc",
		"service.version":             "1.2.3",
		"deployment.environment.name": "dev",
	} {
		if res[key] != want {
			t.Errorf("metric resource %s = %q, want %q", key, res[key], want)
		}
	}
	if res["service.instance.id"] == "" {
		t.Error("metric resource has no service.instance.id; replicas would be indistinguishable")
	}

	spanRes, ok := col.spans["handle request"]
	if !ok {
		t.Fatalf("the span never reached the endpoint; got spans %v", names(col.spans))
	}
	if spanRes["service.name"] != "post-svc" {
		t.Errorf("span resource service.name = %q, want post-svc", spanRes["service.name"])
	}
	if spanRes["service.instance.id"] != res["service.instance.id"] {
		t.Error("spans and metrics of one process carry different service.instance.id")
	}
}

// Requests are counted under the route pattern they matched, however deep
// in the router it is, and never under the path that was asked for.
func TestHTTPHandler_CountsRequestsUnderTheirRoutePattern(t *testing.T) {
	col := startCollector(t)
	shutdown := initFor(t, col.addr)

	router := chi.NewRouter()
	seen := ""
	router.Route("/api/v1", func(r chi.Router) {
		r.Get("/users/{id}/posts", func(w http.ResponseWriter, r *http.Request) {
			seen = chi.URLParam(r, "id")
			w.WriteHeader(http.StatusOK)
		})
	})
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := httptest.NewServer(HTTPHandler("api-gateway", router))
	defer srv.Close()

	for path, want := range map[string]int{
		"/api/v1/users/42/posts": http.StatusOK,
		"/api/v1/users/43/posts": http.StatusOK,
		"/healthz":               http.StatusOK,
		"/nowhere":               http.StatusNotFound,
	} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET %s = %d, want %d", path, resp.StatusCode, want)
		}
	}
	if seen == "" {
		t.Error("the handler did not get its URL parameter: routing was disturbed")
	}

	if err := shutdownWithin(t, shutdown, 10*time.Second); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	col.mu.Lock()
	defer col.mu.Unlock()
	want := map[string]int{"/api/v1/users/{id}/posts": 2, "/healthz": 1, "": 1}
	if len(col.routes) != len(want) {
		t.Errorf("routes = %v, want %v", col.routes, want)
	}
	for route, n := range want {
		if col.routes[route] != n {
			t.Errorf("requests under route %q = %d, want %d (all: %v)", route, col.routes[route], n, col.routes)
		}
	}
}

func TestInit_ReportsGoRuntimeMetrics(t *testing.T) {
	col := startCollector(t)
	shutdown := initFor(t, col.addr)
	if err := shutdownWithin(t, shutdown, 10*time.Second); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	col.mu.Lock()
	defer col.mu.Unlock()
	for name := range col.metrics {
		if strings.HasPrefix(name, "go.") {
			return
		}
	}
	t.Errorf("no go.* runtime metric reached the endpoint; got %v", names(col.metrics))
}

func TestTwoProcessesOfOneServiceGetDifferentInstanceIDs(t *testing.T) {
	instanceID := func() string {
		res, err := newResource(Config{ServiceName: "post-svc"})
		if err != nil {
			t.Fatalf("newResource: %v", err)
		}
		for _, kv := range res.Attributes() {
			if kv.Key == "service.instance.id" {
				return kv.Value.AsString()
			}
		}
		return ""
	}
	first, second := instanceID(), instanceID()
	if first == "" || first == second {
		t.Errorf("instance ids %q and %q should be set and differ", first, second)
	}
}

// Init builds the exporters and the resource without waiting for the
// collector, so it must succeed even when nothing listens there. It used to
// fail in every binary once the SDK's schema differed from ours.
func TestInit_SucceedsBeforeTheCollectorIsReachable(t *testing.T) {
	shutdown := initFor(t, "127.0.0.1:1")
	// Nothing listens, so the final flush cannot be delivered. Shutdown must
	// still return within its deadline rather than hang the binary's exit.
	done := make(chan struct{})
	go func() {
		_ = shutdownWithin(t, shutdown, 2*time.Second)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown did not return with the collector unreachable")
	}
}

func TestInit_WithoutAnEndpointDoesNothing(t *testing.T) {
	shutdown, err := Init(context.Background(), Config{ServiceName: "post-svc"})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func names[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
