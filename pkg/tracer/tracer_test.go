package tracer

import (
	"context"
	"testing"
	"time"
)

// Init with an endpoint builds the exporter and the resource without waiting
// for the collector, so it must succeed even when nothing listens there. It
// used to fail in every binary once the SDK's schema differed from ours.
func TestInit_WithAnEndpointSucceedsBeforeTheCollectorIsReachable(t *testing.T) {
	shutdown, err := Init(context.Background(), Config{
		ServiceName:    "post-svc",
		ServiceVersion: "1.2.3",
		Environment:    "dev",
		Endpoint:       "127.0.0.1:1",
		SampleRatio:    1,
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		t.Errorf("shutdown: %v", err)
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

func TestResourceNamesTheServiceOverTheSDKDefaults(t *testing.T) {
	res, err := newResource(Config{ServiceName: "post-svc", ServiceVersion: "1.2.3", Environment: "dev"})
	if err != nil {
		t.Fatalf("newResource: %v", err)
	}
	got := map[string]string{}
	for _, kv := range res.Attributes() {
		got[string(kv.Key)] = kv.Value.String()
	}
	for key, want := range map[string]string{
		"service.name":                "post-svc",
		"service.version":             "1.2.3",
		"deployment.environment.name": "dev",
	} {
		if got[key] != want {
			t.Errorf("%s = %q, want %q", key, got[key], want)
		}
	}
	if got["telemetry.sdk.language"] != "go" {
		t.Errorf("the SDK's own attributes are missing: %v", got)
	}
	if res.SchemaURL() == "" {
		t.Error("the resource has no schema URL; it should carry the SDK's")
	}
}
