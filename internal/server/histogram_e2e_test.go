package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Saman-ghorayshi/edge-gateway/internal/store"
)

// TestHistogramsEndToEndThroughPipeline verifies the full wiring: a
// request that traverses RequestID → AccessLog → Auth → RateLimit →
// proxy stamps its resolved route into the context, and the /metrics
// endpoint then exports a histogram series carrying that route label.
func TestHistogramsEndToEndThroughPipeline(t *testing.T) {
	up := upstreamEcho("primary")
	defer up.Close()

	srv, h := newTestServer(t, up.URL, up.URL, store.Tenant{
		ID: "t1", APIKeyHash: store.HashAPIKey("gw_test_key"),
		RatePerSec: 1000, Burst: 1000, Enabled: true,
	})
	srv.checker.Start()
	defer srv.checker.Stop()

	// A handful of requests through the real pipeline.
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/x", nil)
		req.Header.Set("X-API-Key", "gw_test_key")
		out := httptest.NewRecorder()
		h.ServeHTTP(out, req)
		if out.Code != http.StatusOK {
			t.Fatalf("request %d: status = %d", i, out.Code)
		}
	}

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := res.Body.String()

	for _, want := range []string{
		"# TYPE edge_gateway_request_duration_seconds histogram",
		`edge_gateway_request_duration_seconds_bucket{route="default",le=`,
		`edge_gateway_request_duration_seconds_count{route="default"} 3`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q after live traffic\n%s", want, body)
		}
	}
}
