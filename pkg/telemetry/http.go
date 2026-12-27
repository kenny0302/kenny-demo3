package telemetry

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

// HTTPHandler instruments a chi router for the HTTP server called name: one
// span and one sample of the HTTP server metrics per request.
//
// The metrics carry the route the request matched, as its pattern
// ("/users/{id}", never "/users/42"), so latency and errors can be read per
// endpoint while the number of series stays bounded. A request that matches
// no route carries none.
func HTTPHandler(name string, router chi.Router) http.Handler {
	routed := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// chi fills the routing context in as it descends, and reuses one it
		// finds on the request. Putting ours there is how the pattern is
		// still readable once the router has returned.
		rctx := chi.NewRouteContext()
		rctx.Routes = router
		r = r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))

		router.ServeHTTP(w, r)

		if pattern := rctx.RoutePattern(); pattern != "" {
			labeler, _ := otelhttp.LabelerFromContext(r.Context())
			labeler.Add(semconv.HTTPRoute(pattern))
		}
	})
	return otelhttp.NewHandler(routed, name,
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	)
}
